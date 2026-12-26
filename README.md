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

`run`, `compare`, `bench` and `soak` write one JSON object per line to
stdout. Keep stderr separate for progress and errors. Use one file per run.
The self-contained report opens in a browser without a web server, scripts
from the network or uploaded data. It includes median ratios, intervals,
filters, phase details and soak results. Failed runs remain inspectable.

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
| Global | `url`, `baseline`, `pid`, `baseline_pid`, `pairs`, `seed`, `order`, `cooldown_ms`, `max_time_wait`, `settle_timeout_ms` |
| Request | `name`, `method`, `path`, `headers` as an array of strings, `body`, `keep_alive` |
| Validation | `expect_status`, `expect_body`, `timeout_ms` |
| Load | `clients`, `warmup_ms`, `duration_ms` or `requests`, `rate` |

Use `run --help` for defaults. A path override replaces the path and query
on both targets. Host, connection management and body framing are automatic.
Use repeatable `--header` entries or `--body-file` for a binary payload
(up to 16 MiB). A scenario file cannot read arbitrary local body files.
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
both PIDs were measured. Each ratio is candidate divided by baseline.
The reported 95% interval uses 1,000 seeded bootstrap resamples of the
median paired ratio. An interval wholly on the wrong side of a gate is a
regression. Overlapping intervals, single pairs and order effects are
inconclusive. A single target checks correctness only. The HTML report
uses default thresholds. Custom gates apply to the check command.

| Exit | Meaning |
| ---: | --- |
| 0 | Passed, or inconclusive without `--strict` |
| 1 | Failed request or soak, missing data, invalid results or operational error |
| 2 | CLI usage error |
| 3 | Regression |
| 4 | Inconclusive comparison under `--strict` |

## Managed fixtures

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
each build, and their legacy phase counts cover IPv4 loopback traffic.
The soak requires the fixture's metrics and upgrade endpoints.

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

## Package version

Run `zig build version -- get` to print the current version. To prepare a
release, run `zig build version -- set MAJOR.MINOR.PATCH` in the checkout.
The pinned `zig-package-version` tool updates `build.zig.zon` and
`src/version.zig` together using the markers in `versions.zon`. Rebuild
to update `--version` and the `revision` field in `run` results.

`zig build test` includes `zig build test-package-version`, which fails
if the versions disagree. The helper is a lazy development dependency
and is skipped when the server fixtures import the driver sources.
