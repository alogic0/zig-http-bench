const std = @import("std");
const common = @import("common.zig");
const scenario = @import("scenario.zig");
const runner = @import("runner.zig");
const report = @import("report.zig");
const version = @import("version.zig").version;
const Text = []const u8;
const help =
    \\zig-http-bench  HTTP/1.1 benchmarks for Linux
    \\
    \\  run      --url http://HOST[:PORT][/PATH] [--baseline URL] [--scenario FILE]
    \\  rollout  --url http://HOST[:PORT][/PATH] [--stop-file FILE] [--max-latency-ms N]
    \\  compare  BEFORE.ndjson AFTER.ndjson
    \\  history  FIRST.ndjson SECOND.ndjson [...] --html HISTORY.html
    \\  report   RESULTS.ndjson --html REPORT.html
    \\  check    RESULTS.ndjson [--strict] [--min-rps-ratio N] [--max-p99-ratio N]
    \\  bench    --candidate-bin FIXTURE [--baseline-bin FIXTURE] [--httpz-bin FIXTURE]
    \\  soak     --server-bin FIXTURE [--cycles N]
    \\
    \\Use 'zig-http-bench COMMAND --help' for details. Runs write NDJSON to
    \\stdout and diagnostics to stderr. Use only servers you may load test.
    \\
    \\  zig-http-bench run --url http://127.0.0.1:8080/healthz --requests 100 > run.ndjson
    \\  zig-http-bench report run.ndjson --html run.html
    \\
;

fn commandHelp(cmd: Text) !Text {
    if (eq(cmd, "run")) return scenario.help;
    if (eq(cmd, "rollout")) return @import("rollout.zig").help;
    if (eq(cmd, "compare")) return
    \\zig-http-bench compare BEFORE.ndjson AFTER.ndjson > comparison.ndjson
    \\Pair two single-target runs by scenario and repetition, in file order.
    \\Both files must use the same workload, client counts, timing and seed.
    \\
    ;
    if (eq(cmd, "check")) return
    \\zig-http-bench check RESULTS.ndjson [options]
    \\  --min-rps-ratio N   Minimum candidate/baseline throughput (default 0.95)
    \\  --max-p99-ratio N   Maximum candidate/baseline p99 (default 1.10)
    \\  --max-cpu-ratio N   Optional maximum CPU per successful request ratio
    \\  --max-rss-ratio N   Optional maximum sampled resident memory ratio
    \\  --min-pairs N       Minimum valid pairs per comparison (default 2)
    \\  --min-p99-samples N Require this many observations in every measured phase
    \\  --release-goals     Apply the 0.5.0 JSON, mixed and high concurrency goals vs httpz
    \\  --strict            Fail on inconclusive comparisons too
    \\Single-target runs are checked for correctness. Paired runs use 95% intervals.
    \\Rollout checks replay the saved latency and failure limits.
    \\
    ;
    if (eq(cmd, "history")) return
    \\zig-http-bench history FIRST.ndjson SECOND.ndjson [...] --html HISTORY.html
    \\Show paired regressions in input order, with each file's baseline and revision.
    \\
    ;
    if (eq(cmd, "report")) return
    \\zig-http-bench report RESULTS.ndjson --html REPORT.html
    \\Create a self-contained offline HTML report from a run, rollout, bench or soak file.
    \\
    ;
    if (eq(cmd, "bench")) return
    \\zig-http-bench bench --candidate-bin FIXTURE [options]
    \\  --baseline-bin FIXTURE  --httpz-bin FIXTURE  --revision LABEL
    \\  --suite core,json,traffic,app,idle,sweep,workers,mixed,offered,rates,edge,startup,streaming,uploads,downloads
    \\  --active-clients N  1..512 concurrent clients for json, traffic, app and workers (default 8)
    \\  --worker-sweep LIST Epoll candidate limits for workers (default auto,1,2,4,8,16)
    \\  --idle-samples N    Minimum reuse observations per idle stage, 101..4096 (default 256)
    \\  app requires web fixtures with account, JSON POST, multipart and static routes
    \\  --startup-samples N     Independent starts per build/pair, 101 to 4096 (default 128)
    \\                          Enabled by startup and edge, 101 starts with --quick
    \\  --sweep-max 128|256|512  --client-cpus LIST  --server-cpus LIST
    \\  --matched-downloads Compare fixed, streamed, file and slow downloads (web mode)
    \\                      Automatic with --suite downloads, optional with streaming
    \\  --quick  --full  --sustained-churn  --pairs N  --duration-ms N
    \\  --order alternating|randomized  --seed N  --cooldown-ms N
    \\  --max-time-wait N  --settle-timeout-ms N
    \\  --candidate-mode MODE  --candidate-scheduler threaded|epoll
    \\  --candidate-workers N  --candidate-hot-wait-ms N  --candidate-stream-window N
    \\  --baseline-mode MODE  --baseline-scheduler threaded|epoll  --baseline-workers N
    \\  --baseline-streaming  --baseline-stream-window N  --stream-duration-ms N
    \\  --matched-uploads   Check /stream-upload on every build at 64 KiB, 1 MiB, 16 MiB
    \\                      Use with --suite uploads (or streaming). Time with --stream-duration-ms.
    \\  --rate N  --offered-clients N  --max-conn N  --metrics 0|1
    \\  --suite rates       Keep-alive JSON with --offered-clients at each selected rate
    \\    --rates LIST      Comma-separated requests/s, up to 16 distinct positive rates
    \\    --capacity-rps N  Instead sweep 25/50/75/90/100/110 percent of measured capacity
    \\  --idle-ms N  --idle-wait-ms N  --idle-peers N
    \\Use the zig-http-server fixture executables. For an HTTP URL use 'run'.
    \\
    ;
    if (eq(cmd, "soak")) return
    \\zig-http-bench soak --server-bin FIXTURE [options]
    \\  --mode MODE  --scheduler threaded|epoll  --workers N  --max-conn N
    \\  --cycles N  --duration-s N  --idle-check-s N  --fd-tolerance N
    \\  --idle-ms N  --header-ms N  --body-ms N  --write-ms N  --overload MODE
    \\  --seed N  --full
    \\Uses the zig-http-server fixture's metrics, overload and upgrade endpoints.
    \\
    ;
    return error.UnknownCommand;
}

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}
fn print(io: std.Io, text: Text) !void {
    var buf: [1024]u8 = undefined;
    var w = std.Io.File.stdout().writerStreaming(io, &buf);
    try w.interface.writeAll(text);
    try w.interface.flush();
}

fn dispatch(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const argv = try init.minimal.args.toSlice(arena);
    const io = init.io;
    if (argv.len < 2 or eq(argv[1], "--help") or eq(argv[1], "-h")) return print(io, help);
    const cmd = argv[1];
    if (eq(cmd, "--version") or eq(cmd, "version")) return print(io, "zig-http-bench " ++ version ++ "\n");
    if (eq(cmd, "help")) return print(io, if (argv.len > 2) try commandHelp(argv[2]) else help);
    const args = try arena.alloc(Text, argv.len - 2);
    for (args, argv[2..]) |*dest, arg| dest.* = arg;
    if (args.len == 1 and (eq(args[0], "--help") or eq(args[0], "-h"))) return print(io, try commandHelp(cmd));
    if (eq(cmd, "run")) {
        const cfg = scenario.parse(io, arena, args) catch |err| {
            common.logStderr(io, "{s}\n", .{scenario.describeError(err)});
            return if (err == error.OutOfMemory) err else error.InvalidArgument;
        };
        return runner.run(io, init.gpa, cfg);
    }
    if (eq(cmd, "rollout")) return @import("rollout.zig").run(io, init.gpa, args);
    if (eq(cmd, "compare")) return @import("compare.zig").run(io, init.gpa, args);
    if (eq(cmd, "history")) return report.history(io, init.gpa, args);
    if (eq(cmd, "report")) return report.run(io, init.gpa, args);
    if (eq(cmd, "check")) return report.check(io, init.gpa, args);
    if (eq(cmd, "bench")) return @import("bench_driver.zig").run(init, true);
    if (eq(cmd, "soak")) return @import("soak_driver.zig").run(init, true);
    return error.UnknownCommand;
}

pub fn main(init: std.process.Init) u8 {
    dispatch(init) catch |err| {
        common.logStderr(init.io, "zig-http-bench failed ({s})\n", .{@errorName(err)});
        return switch (err) {
            error.UnknownCommand, error.InvalidArgument, error.UnknownOption => 2,
            error.Regression => 3,
            error.Inconclusive => 4,
            else => 1,
        };
    };
    return 0;
}
