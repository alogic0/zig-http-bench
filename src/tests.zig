const std = @import("std");
const t = std.testing;
const Io = std.Io;
const common = @import("common.zig");

test {
    _ = @import("runner.zig");
    _ = @import("host.zig");
    _ = @import("worker.zig");
    _ = @import("app.zig");
    _ = @import("order.zig");
    _ = @import("endpoint.zig");
    _ = @import("scenario.zig");
    _ = @import("report.zig");
    _ = @import("upload.zig");
    _ = @import("download.zig");
}

test "the bounded latency reservoir covers early and late samples" {
    var lat = common.LatencyRecorder{ .max_stored_samples = 128 };
    defer lat.deinit(t.allocator);
    for (0..8192) |i| lat.record(t.allocator, i);
    try t.expectEqual(8192, lat.count);
    try t.expectEqual(128, lat.samples.items.len);
    const result = lat.summarize();
    try t.expect(result.p50 > 2500 and result.p50 < 5500);
    try t.expect(result.p99 > 7300);
    try t.expectEqual(8191, result.max);
}

fn serve(listener: *Io.net.Server) void {
    while (listener.accept(t.io)) |stream| {
        defer stream.close(t.io);
        var rbuf: [4096]u8 = undefined;
        var wbuf: [4096]u8 = undefined;
        var reader = stream.reader(t.io, &rbuf);
        var writer = stream.writer(t.io, &wbuf);
        var server = std.http.Server.init(&reader.interface, &writer.interface);
        while (server.receiveHead()) |head| {
            var req = head;
            const matched = req.head.method == .POST and std.mem.eql(u8, req.head.target, "/echo?q=one") and req.head.content_length == 4;
            req.respond(if (matched) "ok" else "missing", .{ .status = if (matched) .created else .not_found }) catch break;
            if (!req.head.keep_alive) break;
        } else |_| {}
    } else |_| {}
}

fn invoke(a: std.mem.Allocator, dir: Io.Dir, argv: []const []const u8, expected: u8) ![]const u8 {
    const result = try std.process.run(a, t.io, .{ .cwd = .{ .dir = dir }, .argv = argv, .timeout = common.makeDeadline(t.io, 10000) });
    errdefer std.debug.print("{s}\n{s}\n", .{ result.stdout, result.stderr });
    try t.expect(result.term == .exited);
    try t.expectEqual(expected, result.term.exited);
    try t.expect(std.mem.indexOf(u8, result.stderr, "secret-test-token") == null);
    try t.expect(std.mem.indexOf(u8, result.stdout, "secret-test-token") == null);
    return result.stdout;
}

test "rate sweeps validate options and report scheduled arrivals even on spawn failure" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    const args = [_][]const u8{ cli, "bench", "--suite", "rates", "--candidate-bin", "./missing", "--quick" };
    _ = try invoke(a, tmp.dir, &args, 2);
    _ = try invoke(a, tmp.dir, &(args ++ .{ "--rates", "20", "--capacity-rps", "50" }), 2);
    _ = try invoke(a, tmp.dir, &(args ++ .{ "--rates", "20", "--rate", "50" }), 2);
    _ = try invoke(a, tmp.dir, &(args ++ .{ "--capacity-rps", "9" }), 2);
    _ = try invoke(a, tmp.dir, &(args ++ .{ "--capacity-rps", "100", "--offered-clients", "0" }), 2);
    _ = try invoke(a, tmp.dir, &(args ++ .{ "--rates", "20", "--duration-ms", "0" }), 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "json", "--rates", "10" }, 2);
    for ([_][]const u8{ "", "0", "5,,10", "1,1", "5,", "-3", "1000000001", "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17" }) |list|
        _ = try invoke(a, tmp.dir, &(args ++ .{ "--rates", list }), 2);
    const result = try std.process.run(a, t.io, .{
        .cwd = .{ .dir = tmp.dir },
        .argv = &(args ++ .{ "--capacity-rps", "100", "--offered-clients", "12" }),
        .timeout = common.makeDeadline(t.io, 10000),
    });
    try t.expect(result.term == .exited and result.term.exited == 1);
    try t.expect(std.mem.indexOf(u8, result.stderr, "RateSweepFailed") != null);
    const failed = result.stdout;
    var lines = std.mem.tokenizeScalar(u8, failed, '\n');
    for ([_]u64{ 25, 50, 75, 90, 100, 110 }) |rps| {
        const row = try std.json.parseFromSliceLeaky(struct {
            phase: []const u8,
            clients: usize,
            offered_rps: u64,
            capacity_rps: u64,
            rate_sweep: @import("worker.zig").Offered.Plan,
            scheduled_requests: u64,
            missed_arrivals: u64,
            attempts: usize,
            ok: bool,
        }, a, lines.next() orelse return error.NoPhase, .{ .ignore_unknown_fields = true });
        try t.expectEqualStrings(try a.print("rps_{d}", .{rps}), row.phase);
        try t.expectEqual(12, row.clients);
        try t.expectEqual(100, row.capacity_rps);
        try t.expectEqual(@import("worker.zig").Offered.Plan{ .points = 6, .targets = 1, .pairs = 1 }, row.rate_sweep);
        try t.expectEqual(rps, row.offered_rps);
        try t.expectEqual((rps + 1) / 2, row.scheduled_requests);
        try t.expectEqual(row.scheduled_requests, row.missed_arrivals);
        try t.expect(row.attempts == 0 and !row.ok);
    }
    try tmp.dir.writeFile(t.io, .{ .sub_path = "failed-rates.ndjson", .data = failed });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "failed-rates.ndjson" }, 1);
}

test "application runs require web fixtures, a nonzero duration and bounded clients" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    const app = [_][]const u8{ cli, "bench", "--suite", "app", "--candidate-bin", "./missing", "--quick" };
    _ = try invoke(a, tmp.dir, &(app ++ .{ "--candidate-mode", "raw" }), 2);
    _ = try invoke(a, tmp.dir, &(app ++ .{ "--baseline-bin", "./missing", "--baseline-mode", "exchange" }), 2);
    _ = try invoke(a, tmp.dir, &(app ++ .{ "--duration-ms", "0" }), 2);
    _ = try invoke(a, tmp.dir, &(app ++ .{ "--active-clients", "513" }), 2);
    const failed = try invoke(a, tmp.dir, &(app ++ .{ "--active-clients", "1" }), 1);
    try t.expect(std.mem.indexOf(u8, failed, "\"workload\":\"app\"") != null);
    try t.expect(std.mem.indexOf(u8, failed, "\"ok\":false") != null);
}

test "app rejects an older fixture missing the validation routes" {
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(t.io, .{});
    defer server.deinit(t.io);
    var future = try t.io.concurrent(serve, .{&server});
    defer future.cancel(t.io);
    try t.expectError(error.ExpectedAppRejection, @import("app.zig").preflight(t.io, t.allocator, server.socket.address.getPort()));
}

test "matched fixture failures retain all three sizes and cannot pass check" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "core", "--matched-uploads" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "core", "--matched-downloads" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "downloads", "--candidate-mode", "exchange" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--sweep-max", "513" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "traffic", "--active-clients", "513" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "json", "--active-clients", "0" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "core", "--active-clients", "8" }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--candidate-bin", "./missing", "--client-cpus", "0--1" }, 2);
    const downloads = try invoke(a, tmp.dir, &.{ cli, "bench", "--candidate-bin", "./missing", "--quick", "--suite", "downloads" }, 1);
    try t.expectEqual(@import("download.zig").cases.len, std.mem.count(u8, downloads, "\"record_type\":\"phase\""));
    try tmp.dir.writeFile(t.io, .{ .sub_path = "failed-downloads.ndjson", .data = downloads });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "failed-downloads.ndjson" }, 1);
    const data = try invoke(a, tmp.dir, &.{
        cli,               "bench",            "--suite",     "uploads",         "--matched-uploads", "--quick", "--duration-ms", "25",
        "--candidate-bin", "./missing-server", "--httpz-bin", "./missing-httpz",
    }, 1);
    const upload = @import("upload.zig");
    var lines = std.mem.tokenizeScalar(u8, data, '\n');
    for ([_][]const u8{ "httpz", "candidate" }) |build| {
        for (upload.cases) |case| {
            const phase = try std.json.parseFromSliceLeaky(struct {
                ok: bool,
                build: []const u8,
                workload: []const u8,
                upload: upload.Metadata,
            }, a, lines.next() orelse return error.NoPhase, .{ .ignore_unknown_fields = true });
            try t.expectEqualStrings(case.name, phase.workload);
            try t.expectEqualStrings(build, phase.build);
            try t.expect(!phase.ok and phase.upload.matched and phase.upload.corruption_rejected == false);
            try t.expectEqual(case.size, phase.upload.file_bytes);
            try t.expectEqual(25, phase.upload.duration_ms.?);
        }
    }
    try tmp.dir.writeFile(t.io, .{ .sub_path = "failed.ndjson", .data = data });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "failed.ndjson" }, 1);
}

test "CLI exercises real sockets, request pacing, reports, failure exits and private headers" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    const version = @import("version.zig").version;
    const shown = try invoke(a, tmp.dir, &.{ cli, "--version" }, 0);
    try t.expectEqualStrings("zig-http-bench " ++ version ++ "\n", shown);
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(t.io, .{});
    defer server.deinit(t.io);
    var future = try t.io.concurrent(serve, .{&server});
    defer future.cancel(t.io);
    const url = try a.print("http://127.0.0.1:{d}/echo?q=one", .{server.socket.address.getPort()});
    const verify_file = &.{ cli, "run", "--url", url, "--clients", "1", "--requests", "1", "--expect-status", "404", "--expect-body-file", "secret-test-token.bin" };
    try tmp.dir.writeFile(t.io, .{ .sub_path = "secret-test-token.bin", .data = "missing" });
    _ = try invoke(a, tmp.dir, verify_file, 0);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "secret-test-token.bin", .data = "missinG" });
    _ = try invoke(a, tmp.dir, verify_file, 1);
    const result = try invoke(a, tmp.dir, &.{ cli, "run", "--url", url, "--baseline", url, "--pairs", "2", "--clients", "1", "--requests", "5", "--rate", "200", "--header", "Authorization: Bearer secret-test-token", "--body", "test", "--expect-status", "201", "--expect-body", "ok" }, 0);
    var lines = std.mem.tokenizeScalar(u8, result, '\n');
    for (0..4) |_| {
        const phase = try std.json.parseFromSliceLeaky(@import("runner.zig").Phase, a, lines.next() orelse return error.NoPhase, .{});
        try t.expectEqualStrings(version, phase.revision);
        try t.expectEqual(5, phase.attempts);
        try t.expectEqual(5, phase.successes);
        try t.expectEqual(4, phase.reused_requests);
        try t.expectEqual(5, phase.scheduled_requests);
        try t.expect(phase.cpu_us_per_req == null and phase.threads == null);
    }
    const summary = try std.json.parseFromSliceLeaky(@import("runner.zig").Summary, a, lines.next() orelse return error.NoSummary, .{});
    try t.expectEqualStrings(version, summary.revision);
    try t.expectEqual(2, summary.valid_pairs);
    try t.expect(lines.next() == null);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "results.ndjson", .data = result });
    _ = try invoke(a, tmp.dir, &.{ cli, "report", "results.ndjson", "--html", "out.html" }, 0);
    const html = try tmp.dir.readFileAlloc(t.io, "out.html", a, .limited(2 * 1024 * 1024));
    try t.expect(std.mem.indexOf(u8, html, "</html>") != null);
    const fresh = try invoke(a, tmp.dir, &.{ cli, "run", "--url", url, "--clients", "3", "--requests", "7", "--no-keep-alive", "--expect-status", "404" }, 0);
    const measured = try std.json.parseFromSliceLeaky(@import("runner.zig").Phase, a, fresh, .{});
    try t.expectEqual(7, measured.successes);
    try t.expectEqual(0, measured.reused_requests);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "fresh.ndjson", .data = fresh });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "fresh.ndjson" }, 0);
    const combined = try invoke(a, tmp.dir, &.{ cli, "compare", "fresh.ndjson", "fresh.ndjson" }, 0);
    try t.expect(std.mem.indexOf(u8, combined, "saved_runs") != null);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "comparison.ndjson", .data = combined });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "comparison.ndjson", "--strict" }, 4);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "second<&>.ndjson", .data = combined });
    _ = try invoke(a, tmp.dir, &.{ cli, "history", "results.ndjson", "second<&>.ndjson", "--html", "history.html" }, 0);
    const history = try tmp.dir.readFileAlloc(t.io, "history.html", a, .limited(2 * 1024 * 1024));
    try t.expect(std.mem.indexOf(u8, history, "second&lt;&amp;&gt;.ndjson") != null);
    try t.expect(std.mem.count(u8, history, "class='run'") == 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "history", "results.ndjson", "comparison.ndjson", "--html", "results.ndjson" }, 2);
    try t.expectEqualStrings(result, try tmp.dir.readFileAlloc(t.io, "results.ndjson", a, .limited(2 * 1024 * 1024)));
    _ = try invoke(a, tmp.dir, &.{ cli, "history", "results.ndjson", "fresh.ndjson", "--html", "history.html" }, 1);
    _ = try invoke(a, tmp.dir, &.{ cli, "compare", "results.ndjson", "fresh.ndjson" }, 1);
    const bad = try invoke(a, tmp.dir, &.{ cli, "run", "--url", url, "--clients", "1", "--requests", "1", "--expect-status", "200" }, 1);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "failed.ndjson", .data = bad });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "failed.ndjson" }, 1);
    _ = try invoke(a, tmp.dir, &.{ cli, "run", "--url", url, "--clients", "0" }, 2);
}

test "startup validates sample bounds and preserves both phases on spawn failure" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    for ([_][]const u8{ "0", "100", "4097", "invalid" }) |n|
        _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "startup", "--startup-samples", n }, 2);
    _ = try invoke(a, tmp.dir, &.{ cli, "bench", "--suite", "core", "--startup-samples", "128" }, 2);
    const rows = try invoke(a, tmp.dir, &.{ cli, "bench", "--candidate-bin", "./missing", "--quick", "--suite", "startup" }, 1);
    try t.expectEqual(2, std.mem.count(u8, rows, "\"record_type\":\"phase\""));
    try t.expectEqual(2, std.mem.count(u8, rows, "\"ok\":false"));
    try tmp.dir.writeFile(t.io, .{ .sub_path = "startup.ndjson", .data = rows });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "startup.ndjson" }, 1);
}
