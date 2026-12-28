# zig-http-bench

A standalone HTTP/1.1 load generator, comparison tool and offline report
viewer for Linux. It uses Zig 0.17.1, libc and the Zig standard library.
No server package is needed to run it against an HTTP URL. The original
fixture drivers came from `zig-http-server` at `fe3f1f6`.

## Build and run

```sh
zig build
zig build test
zig build test -Doptimize=safe
zig-out/bin/zig-http-bench --version
zig-out/bin/zig-http-bench --help
```

The default executable is optimized for speed. To install in a user-owned
prefix, run `zig build --prefix "$HOME"` and put `$HOME/bin` on the PATH.
In the examples below, set `bench=zig-out/bin/zig-http-bench` or use the
installed executable. Start with a small load on a server you may test.

```sh
bench=zig-out/bin/zig-http-bench
"$bench" run --url http://127.0.0.1:8080/healthz --requests 100 > health.ndjson
"$bench" check health.ndjson
"$bench" report health.ndjson --html health.html
```

`run`, `rollout`, `compare`, `bench` and `soak` write one JSON object per line to
stdout. Keep stderr separate for progress and errors. Use one file per run.
The self-contained report opens in a browser without a web server, scripts
from the network or uploaded data. It includes median ratios, intervals,
filters, phase details and soak results. Failed runs remain inspectable.

## Watch a deployment

Use `rollout` to catch a single slow response, including an HTTP 200 after
an ingress retry. Run this against an authorized HTTP test endpoint. This
example sends four GETs per second for two minutes.

```sh
"$bench" rollout --url http://127.0.0.1:8080/api/healthz \
  --host app.example.test --duration-ms 120000 --interval-ms 250 \
  --timeout-ms 8000 --max-latency-ms 1000 --max-failures 0 --max-spikes 0 \
  > rollout.ndjson
"$bench" check rollout.ndjson
"$bench" report rollout.ndjson --html rollout.html
jqz --ndjson 'where(.record_type=="rollout_sample") | where(.ok==false or .spike)' rollout.ndjson
```

Omit `--host` for the URL's own authority. To cover an upgrade and rollback
of variable length, add `--stop-file PATH` and give `--duration-ms` enough
time for both. Choose a fresh path per run. Wait for a successful sample,
perform the changes, create the file after stabilization, and wait for the
process to exit. An existing marker is a usage error. With this option,
reaching the duration before seeing the marker fails the run.

The default is one GET per second for 60 seconds. Each GET uses a new
connection with an 8-second timeout covering connect and response. Use
`--expect-status` (default 200) and optionally `--expect-body` for exact
checks. The clock schedules starts independently of response time. Late
slots and arrivals above the 64 in-flight limit count as missed. The
generator finishes outstanding requests before emitting the summary.

Each `rollout_sample` record flushes on completion. Use zero-based `index`
for scheduled order and `started_ms` (Unix time) to correlate logs.
`elapsed_ms` rounds up to the next whole millisecond. `ok` covers the
HTTP exchange and the configured checks. `failure` identifies the stage.
`spike` is true for any elapsed time above `--max-latency-ms` (default
1000), even when the response succeeds. A slow failure counts in both
totals. The final `rollout_summary` contains the limits, counts, peak,
`missed_arrivals`, `stop_reason`, and `passed`. Exit 3 means a missed
arrival, unmet stop condition, no observations, or more failures or spikes
than allowed. Both allowances default to zero. The offline `check` command
recomputes the verdict and rejects truncated or inconsistent results.

## Compare two live services

```sh
"$bench" run --url http://127.0.0.1:8080/healthz \
  --baseline http://127.0.0.1:8081/healthz \
  --name health --pairs 6 --clients 128 --rate 5000 \
  --warmup-ms 500 --duration-ms 3000 --cooldown-ms 500 \
  --seed 42 --order randomized > live.ndjson
"$bench" report live.ndjson --html live.html
"$bench" check live.ndjson --min-rps-ratio 0.95 --max-p99-ratio 1.10 --strict
```

Each measured phase above schedules 15,000 requests across all clients.
The candidate and baseline run one at a time. Six randomized pairs put
each build first three times. A seed makes the order reproducible.
`--order alternating` starts with the baseline. Raw records include the
pair ID and zero-based position. Runs with no baseline default to one
repetition. A live comparison defaults to six.

### Remote load generation

Copy the executable to a compatible Linux load-generator machine or build
it there. Run it there with the service's DNS name or IP in `--url` and
optionally `--baseline`. All client connections originate on that machine.
DNS is resolved once per target, preferring IPv4 where available. IPv6
literals need brackets. For instance, use `http://[::1]:8080/healthz`.
The tool supports cleartext HTTP/1.1. It rejects HTTPS and embedded URL
credentials and does not follow redirects. Check the expected status
directly. Use a trusted test network and avoid production credentials.

For local services, `--pid PID` and `--baseline-pid PID` sample the specified
processes via Linux procfs. This adds CPU per successful request, RSS,
peak RSS, thread count and open descriptors. Omit these flags for remote
servers. Missing server data is null in phases and has zero measured pairs
in summaries. Client CPU and TCP counts always refer to the generator.

### Isolate connection churn

`--no-keep-alive` creates a new socket for every request. To reduce
carryover between tests, set `--cooldown-ms` and optionally use
`--max-time-wait 5000 --settle-timeout-ms 60000`. The latter waits before
each endpoint phase, including warmup, and fails if the ceiling is still
exceeded at the deadline. Counts include all IPv4 and IPv6 TIME_WAIT
sockets visible in the generator's network namespace, including unrelated
traffic. The tool never changes kernel settings. Use a dedicated generator
or network namespace when host connection state is a confounder.

If there are at least two valid pairs in each order, the tool compares
the median ratios when the candidate ran first and second. If the larger
median exceeds the smaller by more than 20% for throughput or p99, it
marks the comparison `order_sensitive`. This heuristic flags an unreliable
comparison. It cannot identify the cause.

## Scenarios and response checks

```sh
"$bench" run --scenario examples/health.json > health.ndjson
"$bench" run --scenario examples/compare.json > comparison.ndjson
"$bench" run --url http://127.0.0.1:8080/items \
  --method POST --header 'Content-Type: application/json' \
  --body '{"name":"test"}' --expect-status 201 \
  --expect-body 'created' --clients 1 --requests 1 > create.ndjson
```

Scenario files are JSON objects with a nonempty `scenarios` array. Use
[the health example](examples/health.json) or [the comparison example](examples/compare.json).
Global CLI options override the corresponding JSON keys. The per-workload
CLI flags apply to a single run without a scenario file.

| Scope | Fields |
| --- | --- |
| Global | `client_cpus`, `url`, `baseline`, `pid`, `baseline_pid`, `pairs`, `seed`, `order`, `cooldown_ms`, `max_time_wait`, `settle_timeout_ms` |
| Request | `name`, `method`, `path`, `headers` as an array of strings, `body`, `keep_alive` |
| Validation | `expect_status`, `expect_body`, `timeout_ms` |
| Load | `clients`, `warmup_ms`, `duration_ms` or `requests`, `rate` |

Use `run --help` for defaults. A path override replaces the path and query
on both targets. Host, connection management and body framing are automatic.
Use repeatable `--header` entries or `--body-file` for a binary payload
(up to 16 MiB). Use `--expect-body-file FILE` to compare each response
against a binary file of up to 16 MiB. The driver loads it once before
timing and checks every byte and the decoded length on both endpoints.
Choose one of `--expect-body` and `--expect-body-file`. File paths are
available only on the command line. Scenario files cannot read local files.
Response matching compares exact bytes after HTTP framing without decompressing
content. The tool omits URLs, request headers and bodies from results. Use
a non-sensitive scenario name. A request header or body in a paired
scenario is sent to **both** targets.

The worker uses one request at a time per connection. Rate zero means
each client sends its next request when the prior one finishes. A positive
rate spaces arrivals across clients from a shared start time. Latency
includes lateness relative to schedule and TCP setup for fresh connections.
A time-limited run finishes requests already in flight. Missed arrivals
fail the phase. An exact count runs to completion. The connect and HTTP
exchange each have a timeout. A server-requested close results in a fresh
dial on the next request. Failures are recorded without retrying that request.
The default is 8 clients, 2 seconds, HTTP 200, with reuse enabled.

Counts, bytes, maxima and histogram buckets cover the whole phase.
Percentiles use bounded per-client reservoir samples for long runs.
The phase distribution weights each client's sample by its actual
observation count. A client completing twice as many requests contributes
twice as much weight even if both clients fill their reservoirs. When
every observation fits, the percentiles are exact.
The endpoint runner holds up to 250,000 samples per client and one million
across clients for each latency metric. Keep comparisons on the same
generator build. Time to first byte includes the first bytes of an interim
response, if any. Long warmups use separate connections from measurements.

## Saved baselines and CI

```sh
"$bench" run --scenario examples/health.json --pairs 6 > before.ndjson
# After changing the service, repeat the same workload.
"$bench" run --scenario examples/health.json --pairs 6 > after.ndjson
"$bench" compare before.ndjson after.ndjson > delta.ndjson
"$bench" report delta.ndjson --html delta.html
"$bench" check delta.ndjson --strict
```

`compare` accepts two single-target `run` files, checks matching scenario
names, methods, load settings, expected statuses and repetition IDs, then
pairs them in file order. Since private request content is omitted, keep
the URL path, body and headers equivalent yourself. Separate historical
runs cannot disentangle time-dependent host effects. Prefer a live paired
comparison for release decisions.

The default check requires throughput at least 0.95× and p99 at most
1.10× the baseline. Use `--max-cpu-ratio 1.05` to add a CPU ceiling when
both PIDs were measured. Add `--max-rss-ratio 1.10` to check sampled
resident memory after each phase. Missing or zero RSS samples make
this check inconclusive. Both resource checks are opt-in and independent.
Each ratio is candidate divided by baseline.
The reported 95% interval uses 1,000 seeded bootstrap resamples of the
median paired ratio. An interval wholly on the wrong side of a gate is a
regression. Overlapping intervals, single pairs and order effects are
inconclusive. A single target checks correctness only. The HTML report
uses default thresholds. Custom gates apply to the check command.

Use `check FILE --min-pairs 6 --min-p99-samples 101 --strict` to require
six complete pairs and at least 101 latency observations on each side of
every measured pair. Insufficient samples yield an inconclusive verdict.
Add `--release-goals` to apply these additional targets to httpz comparisons.

| Scenario | Minimum rate ratio | Maximum CPU per request ratio | Maximum p99 ratio |
| --- | ---: | ---: | ---: |
| JSON at 8 clients | 1.50 | 0.80 | 1.10 |
| 70/20/5/5 traffic at 8 clients | 1.60 | 0.75 | 1.10 |
| At least 128 active clients | 0.95 | optional | 1.05 |

Tighter explicit limits still apply. Other baselines keep the ordinary
thresholds. A check assesses only the scenarios present in the input.

| Exit | Meaning |
| ---: | --- |
| 0 | Passed, or inconclusive without `--strict` |
| 1 | Failed request or soak, missing data, invalid results or operational error |
| 2 | CLI usage error |
| 3 | Regression or failed rollout limits |
| 4 | Inconclusive comparison under `--strict` |

### Historical regression report

```sh
"$bench" history first.ndjson second.ndjson latest.ndjson --html history.html
```

Pass two or more complete paired runs in chronological order. The offline
report shows the original baselines, paired intervals and default verdicts
for each file. Search for a workload or revision and select “Needs review”
to follow regressions and inconclusive measurements. Runs retain independent
baselines. Use `compare` first for single-target captures.

For timed managed workloads, set `--revision LABEL` on each capture.
History also shows the change in candidate medians since the last matching
revision. These ratios are descriptive. The tool matches workload, phase,
baseline name, mode, scheduler, configured workers, hot wait, duration, load,
capacity, idle settings, instrumentation, seed, CPU lists and Zig version.
Use the same machine, fixture contract and build flags throughout. The
report skips these ratios for legacy files without a duration, failed runs,
single pairs, saturation and order effects.

### CPU placement and saturation

`run` and `bench` accept `--client-cpus 0-3,8` on Linux. The JSON key for
`run` is `client_cpus`. Managed fixtures also accept `--server-cpus 4-7`.
Pick CPU IDs allowed by the caller's initial affinity, preferably with
different physical cores for each group. Each unspecified mask inherits
the original affinity. Only the benchmark and its own child processes
are affected. The driver records both requested lists in managed phases.

Managed phases and local `run` phases with a PID can also report
`server_cpu_ticks`. Its `user` and `system` fields are deltas from the same
two Linux process snapshots used for total CPU. The `per_second` field
gives the clock tick frequency. At 100 ticks/s each tick represents 10 ms
of process CPU time. The split is null when either sample is unavailable,
the process start time changes, counters go backwards, the frequency is
unknown or fewer than 20 ticks were recorded in total.

The HTML report estimates user and system µs per successful request.
These values may sum to a slightly different total because of tick
rounding. CPU comparisons and gates continue to use `cpu_us_per_req`
from the higher-resolution process clock when available.

The `saturation` flags report CPU time at or above 95% of the available
logical CPU time for phases at least 250 ms long. They also flag a sampled
TIME_WAIT count at or above 90% of the kernel's `tcp_max_tw_buckets` limit.
A high server CPU value is informational. High generator CPU or TCP pressure
makes affected paired comparisons inconclusive even when all requests
succeed. Use `check --strict` to fail on these conditions. A missing
kernel reading cannot establish saturation. Affinity alone cannot
account for cgroup quotas, other processes or contention between siblings.

## Managed fixtures

Use `--suite json,traffic --active-clients 8` for focused, continuous
keep-alive comparisons. The client count accepts 1 to 512. Each suite
starts a fresh process and warms it with 20 requests per client.
`json` checks the health response. In `traffic`, each client repeats
20 requests with staggered starting positions. Each cycle contains 14
JSON responses, four 1 KiB POST echoes, one 64 KiB multipart upload and
one 64 KiB download. All four routes must succeed, including exact
response bytes. The phase records the completed counts under `traffic`.
Partial cycles can slightly change proportions. This synthetic mix is
separate from `mixed`, which keeps 120 idle connections alongside eight
active clients. The `full` suite includes `traffic`.

The opt-in `--suite app` needs web fixtures with the application routes.
Each client cycles through four authenticated account lookups, two JSON
searches, one 64 KiB multipart import and one each of HTML, CSS and JS.
Clients start at different positions. Checks cover the bearer token,
session and locale cookies, account path and query, and exact response
bodies. A preflight tests rejection of invalid credentials, malformed JSON
and corrupt file content. The `app` counts show the actual mix. Assets
are in memory and the credentials and records are synthetic.

Use `--suite workers --worker-sweep auto,4,6,8 --active-clients 128` for
an epoll JSON sweep. The default grid is `auto,1,2,4,8,16`. Specify up to
16 distinct limits from 1 to 512, with `auto` or `0` for the server default.
Each pair rotates the order of settings. Every cell uses a fresh process,
the same connection limit and its own warmup. Only the candidate's limit
changes. Each supplied reference runs again for each cell. Compare
`worker_json` phases by label and inspect saturation before choosing a limit.

Idle stages repeat the full gap and reuse every open connection until
they reach `--idle-samples` observations (101 to 4096, default 256, quick
101). Setup requests count toward successes but never toward reuse
latency. The driver records the number of rounds and the gap. Allow time
for all rounds, especially at eight peers. Older idle captures with fewer
than 101 observations per stage are inconclusive.

For a separate diagnostic run, use `--metrics 1` and open the HTML report.
The server timings table shows counts, means and maxima for the ready
queue, worker handoff, handler and socket operations when available.
Fixtures that expose `ready_queue_log2_us` and `handler_log2_us` also
show the p99 range from the corresponding 32-bucket histogram. The
first bucket covers times below one microsecond. Each successive
bucket doubles the upper bound, and the last includes all larger values.
Snapshots are cumulative since fixture startup and can include warmup,
prior phases and the metrics request itself. Times overlap and include
blocking I/O. Instrumentation adds work, so leave it off for release tests.

`bench` and `soak` support the server-specific protocol extracted from
`zig-http-server/bench`. That repository builds its own fixture binaries,
including httpz. It still supports `zig build bench` and `zig build soak`.
The standalone tool needs only the executable paths for these commands.

```sh
fixtures="$HOME/prog/zig-http-server/bench/zig-out/bin"
"$bench" bench --candidate-bin "$fixtures/fixture-server" \
  --httpz-bin "$fixtures/fixture-httpz" --candidate-scheduler epoll \
  --quick --suite core,sweep,offered --idle-ms 5000 > fixtures.ndjson
"$bench" soak --server-bin "$fixtures/fixture-server" --scheduler epoll \
  --cycles 4 --duration-s 5 --idle-check-s 2 > soak.ndjson
"$bench" check soak.ndjson
```

The fixture suite adds idle peers, mixed traffic, multipart, slow readers,
streaming, overload, upgrade and recovery tests. Use `bench --help` and
`soak --help` for the fixture flags. Fixture runs default to alternating
order for historical compatibility. Their TIME_WAIT ceiling applies before
each build. Managed benchmark phases include IPv4 and IPv6 counts for the
generator's network namespace. The soak requires the fixture's metrics
and upgrade endpoints.

For longer comparisons, use e.g. `--suite sweep --sweep-max 512 --pairs 8
--order randomized --duration-ms 10000`. The sweep starts at 1, 8, 32,
128 clients and optionally continues to 256 or 512. The default ends
at 128. Timed sweeps honor the full requested duration outside quick
mode. Workers start behind a shared gate and each phase retains at most
one million latency samples per metric. Counts include every request.

### Compare servers under the same offered load

```sh
"$bench" bench --candidate-bin "$fixtures/fixture-server" \
  --httpz-bin "$fixtures/fixture-httpz" --candidate-scheduler epoll \
  --suite rates --offered-clients 128 --rates 5000,10000,20000 \
  --duration-ms 2000 --pairs 6 --order randomized --idle-ms 5000 > rates.ndjson
"$bench" report rates.ndjson --html rates.html
"$bench" check rates.ndjson --strict
```

The `rates` suite sends checked keep-alive JSON requests to a fresh fixture
at each rate. Supply up to 16 distinct integer rates (requests/s) or replace
`--rates` with `--capacity-rps N`. Measure N first with `--suite json` on a
reference server using the same CPU placement and client count. The
capacity sweep uses 25%, 50%, 75%, 90%, 100% and 110% of N, rounded down.
Use N of at least 10. Each rate must be between 1 and one billion. Every target
receives the same absolute rates. The starting rate rotates between pairs.
Use `--suite offered --rate N` for a single rate with a separate churn trial.

Each `rate_json/rps_N` phase records three latency distributions for the
same successful requests. Each client can have one request in flight.

- `latency_us` runs from scheduled arrival through the response. The p99
  comparison uses this value.
- `schedule_delay_us` measures how late the attempt began. It can include
  client scheduling delays and time waiting on an earlier response.
- `request_latency_us` runs from the actual attempt through the response,
  including a fresh connection when needed.

For each rate, `summary.p99_us` compares scheduled latency and controls
the p99 gate. The optional `summary.request_p99_us` estimates how latency
changed after the attempt started. It pairs candidate and reference p99s
by run ID and reports the median ratio with a 95% bootstrap interval.
`check`, `report` and `history` show this diagnostic separately. It requires
two or more complete pairs, at least 101 observations per run and positive
request p99s. Older files without this field keep their original verdicts.

Do not add the p99 values. They can come from different requests.
`scheduled_requests` counts planned arrivals and `attempts` counts actual
starts, including failed attempts. `missed_arrivals` counts the difference.
Any missed arrival or failed request fails the phase. A sweep continues
through all rates and retains partial results even if a high rate fails.
Both `bench` and `check` exit unsuccessfully if any target fails a rate,
including a reference build when the candidate completes its full load.
Each `rate_sweep` records the planned number of rates, targets and pairs so
`check` can detect a missing final rate even in a single-build run.
The `check` and `report` commands flag the first rate where the median
request p99 reaches twice its value at the lowest rate for that build.
This diagnostic needs at least two runs and 101 observations per run at
each rate up to that point. It stops at an incomplete or generator-limited
rate. Inspect the scheduling delay before attributing a slowdown to the
server.

### Measure startup

```sh
"$bench" bench --candidate-bin "$fixtures/fixture-server" \
  --httpz-bin "$fixtures/fixture-httpz" --candidate-scheduler epoll \
  --suite startup --startup-samples 128 --pairs 6 --order randomized \
  --seed 20261227 > startup.ndjson
"$bench" check startup.ndjson
"$bench" report startup.ndjson --html startup.html
```

Each build gets a fresh process per observation. Every process serves
exactly two checked `GET /healthz` requests on separate TCP connections.
The first successful dial carries the first request. Both fixtures
use the same timed READY handshake and the same connection procedure.
The driver retries connection refusals only until that first dial succeeds.
This handles fixtures that print their port before calling listen.
The driver skips warmup, thread settling, probe connections and procfs
snapshots between process creation and the two requests.

To measure the cost of reserving a large connection pool, add
`--max-conn 65536`. The candidate and local baseline use this limit
(default 128). The httpz fixture uses 8192. Both startup phases record
`connection_limit` and `idle_timeout_ms` (2000), even on a failed launch.
The HTML report shows the limit beside the number of starts.

- `startup_first` and `startup_followup` measure from the successful
  dial attempt through the exact response body. Their rates divide
  completed requests by the sum of these request intervals. The rates
  exclude process launches and teardown. The usual p99 and rate checks
  apply independently to both workloads.
- Each phase carries `startup.launch_to_connect_us` and
  `startup.launch_to_response_us`, timed from the call to spawn through
  the first established TCP connection or complete response, respectively.
  These include any refused attempts counted in `startup.connection_refusals`.
  The connection measurement includes the successful handshake and port
  announcement. The `startup_first` summary adds paired p50 and p99 ratios
  for each launch interval, for example `startup.launch_to_response_p99_us`.
  Launch intervals are diagnostic. Resource samples are unavailable and
  the raw phase resource fields contain zeroes.
- The default is 128 independent starts per build per pair, or 101 with
  `--quick`. Set `--startup-samples` to 101–4096. The lower bound keeps
  the p99 index below the maximum. More samples help stabilize tails.
  Sample count, exact payload length, latency counts and both workloads
  are required. A failed start stops that batch and retains both failed
  phase records.

The `edge` suite includes the same measurement once, including when both
suite names are selected. This replaces the old `edge_cold_start` workload,
which combined the first request with 15 later connections on one process.
Avoid comparing these two methods as a single time series.

### Compare downloads

```sh
"$bench" bench --candidate-bin "$fixtures/fixture-server" \
  --httpz-bin "$fixtures/fixture-httpz" --candidate-scheduler epoll \
  --suite downloads --duration-ms 2000 --pairs 6 > downloads.ndjson
"$bench" report downloads.ndjson --html downloads.html
```

`--suite downloads` automatically matches the source on both web fixtures.
Use `--matched-downloads` with `--suite streaming` to include uploads too.
At 64 KiB, 1 MiB and 16 MiB, separate cases exercise a prebuilt fixed
buffer, a producer yielding 64 KiB memory slices and a real file. Two
paced producers use fixed request counts at 64 KiB and 1 MiB. All builds
receive the same path and byte checks. Each fixture uses its own framing
for streams, including chunked replies from httpz. The client validates
every payload byte and probes recovery. The `download` object records
the source, path, byte count and duration or count. Matched runs require
fixtures supporting these routes. The older `streaming` mode without this
flag still compares a streaming reader with httpz's fixed memory body.

### Compare multipart uploads

Use `--suite uploads` for multipart transfers alone. The `streaming` suite
already includes these uploads. Add `--matched-uploads` when all fixtures
implement the byte-checking `POST /stream-upload` route.

```sh
"$bench" bench --candidate-bin "$fixtures/fixture-server" \
  --httpz-bin "$fixtures/fixture-httpz" --candidate-scheduler epoll \
  --suite uploads --matched-uploads --pairs 6 --order alternating \
  --stream-duration-ms 1000 > uploads.ndjson
"$bench" check uploads.ndjson --strict
"$bench" report uploads.ndjson --html uploads.html
```

Each target receives the same multipart files of 64 KiB, 1 MiB and 16 MiB.
The driver first sends a corrupt 64 KiB file to a separate process for
each target and requires HTTP 400. Each measured size uses a fresh process,
one warmup request and four keep-alive clients. Valid uploads must return
HTTP 200 with exactly `ok`, `ok:1048576` and `ok:16777216`, respectively.
Failed checks on either side leave failed records and a nonzero exit.
To compare a second server revision, add `--baseline-bin PATH`. Matched
uploads use the same route independently of `--baseline-streaming`.

With `--suite uploads`, `--duration-ms` also sets the upload duration
when `--stream-duration-ms` is omitted. Without a duration, fixed request
counts apply. Each upload phase's `upload` object records the file and
body sizes, route, validation mode, probe result and measurement limits.
`bytes` and `cpu_us_per_gib` count successful multipart bodies including
the framing. Paired summaries include CPU per GiB and `matched_uploads`.

Without `--matched-uploads`, older buffered fixtures keep their 64 KiB
`/upload` route, which checks length alone. Larger uploads run only on
streaming targets. The legacy `streaming` suite keeps fixed upload counts.
Choose matched mode for comparisons where validation costs matter.

## Inspect raw results

```sh
jqz --ndjson 'where(.record_type=="phase" and .phase=="measure") | [.workload,.build,.successes,.rps,.latency_us.p99,.ok]' live.ndjson
jqz --ndjson 'where(.record_type=="summary") | [.workload,.valid_pairs,.rps.ratio_median,.order_sensitive]' live.ndjson
```

To inspect the approximate server CPU split in µs per successful request,
use a capture with local process measurements.

```sh
jqz --ndjson 'where(.record_type=="phase" and .phase!="warmup" and (.server_cpu_ticks? ?? null) != null and .successes>0)
  | {build,workload,phase,
     user_us:divide(.server_cpu_ticks.user*1000000,.server_cpu_ticks.per_second*.successes,3),
     system_us:divide(.server_cpu_ticks.system*1000000,.server_cpu_ticks.per_second*.successes,3)}' live.ndjson
```

## Package version

Run `zig build version -- get` to print the current version. To prepare a
release, run `zig build version -- set MAJOR.MINOR.PATCH` in the checkout.
The pinned `zig-package-version` tool updates `build.zig.zon` and
`src/version.zig` together using the markers in `versions.zon`. Rebuild
to update `--version` and the `revision` field in `run` results.

`zig build test` includes `zig build test-package-version`, which fails
if the versions disagree. The helper is a lazy development dependency
and is skipped when the server fixtures import the driver sources.
