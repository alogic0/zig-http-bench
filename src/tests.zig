const std = @import("std");
const t = std.testing;
const Io = std.Io;
const common = @import("common.zig");

test {
    _ = @import("runner.zig");
    _ = @import("rollout.zig");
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

test "rate check and report expose paired request p99 while only scheduled p99 gates" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    const check = [_][]const u8{ cli, "check", "rates.ndjson", "--strict" };
    const unchanged = common.computePairedRatioStats(a, &.{ 100, 100 }, &.{ 100, 100 }, 1, 42);
    const doubled = common.computePairedRatioStats(a, &.{ 20, 20 }, &.{ 40, 40 }, 1, 42);
    const Case = enum { complete, legacy, zero, missing, failed };
    for (std.enums.values(Case)) |case| {
        var file: Io.Writer.Allocating = .init(a);
        for (0..2) |id| {
            for ([_][]const u8{ "baseline", "candidate" }, 0..) |name, i| {
                if (case == .missing and i == 1 and id == 1) continue;
                const request: u64 = if (i == 0) 20 else if (case == .zero and id == 0) 0 else 40;
                try std.json.Stringify.value(.{
                    .record_type = "phase",
                    .workload = "rate_json",
                    .phase = "rps_1000",
                    .build = name,
                    .paired_run_id = id,
                    .clients = 8,
                    .measurement_ms = 1000,
                    .offered_rps = 1000,
                    .scheduled_requests = 1000,
                    .attempts = 1000,
                    .missed_arrivals = 0,
                    .successes = 1000,
                    .rps = 1000,
                    .ok = case != .failed or i != 0,
                    .latency_us = .{ .p99 = 100, .count = 1000 },
                    .schedule_delay_us = .{ .p99 = 100 - request, .count = 1000 },
                    .request_latency_us = .{ .p99 = request, .count = 1000 },
                }, .{}, &file.writer);
                try file.writer.writeByte('\n');
            }
        }
        try std.json.Stringify.value(.{
            .record_type = "summary",
            .workload = "rate_json",
            .phase = "rps_1000",
            .baseline_build = "baseline",
            .candidate_build = "candidate",
            .pairs_total = 2,
            .valid_pairs = 2,
            .rps = unchanged,
            .p99_us = unchanged,
            .request_p99_us = if (case == .legacy) null else doubled,
        }, .{ .emit_null_optional_fields = false }, &file.writer);
        try tmp.dir.writeFile(t.io, .{ .sub_path = "rates.ndjson", .data = file.written() });
        const result = try invoke(a, tmp.dir, &check, if (case == .missing or case == .failed) 1 else 0);
        const present = case == .complete;
        try t.expectEqual(present, std.mem.indexOf(u8, result, "request p99 2.000× [2.000, 2.000]") != null);
        if (present) {
            try t.expect(std.mem.indexOf(u8, result, "scheduled p99 [1.000, 1.000]") != null);
            _ = try invoke(a, tmp.dir, &(check ++ .{ "--max-p99-ratio", "0.95" }), 3);
        }
        _ = try invoke(a, tmp.dir, &.{ cli, "report", "rates.ndjson", "--html", "rates.html" }, 0);
        const html = try tmp.dir.readFileAlloc(t.io, "rates.html", a, .limited(1024 * 1024));
        try t.expectEqual(present, std.mem.indexOf(u8, html, "Request p99 · diagnostic") != null);
    }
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
        try t.expect(phase.server_cpu_ticks == null);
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
    const rows = try invoke(a, tmp.dir, &.{
        cli,       "bench",   "--candidate-bin", "./missing",  "--httpz-bin", "./missing-httpz",
        "--quick", "--suite", "startup",         "--max-conn", "65536",
    }, 1);
    try t.expectEqual(4, std.mem.count(u8, rows, "\"record_type\":\"phase\""));
    try t.expectEqual(4, std.mem.count(u8, rows, "\"ok\":false"));
    try t.expectEqual(2, std.mem.count(u8, rows, "\"connection_limit\":65536"));
    try t.expectEqual(2, std.mem.count(u8, rows, "\"connection_limit\":8192"));
    try t.expectEqual(4, std.mem.count(u8, rows, "\"idle_timeout_ms\":2000"));
    try tmp.dir.writeFile(t.io, .{ .sub_path = "startup.ndjson", .data = rows });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "startup.ndjson" }, 1);
}

// Hold the first request until a second connection arrives. A serial polling
// loop would miss this overlap and time out. Touch the caller's stop marker
// before releasing the slow response to check draining on completion.
fn serveRollout(listener: *Io.net.Server, dir: Io.Dir) !void {
    var streams: [2]Io.net.Stream = undefined;
    var accepted: usize = 0;
    defer for (streams[0..accepted]) |s| s.close(t.io);
    for (&streams) |*s| {
        s.* = try listener.accept(t.io);
        accepted += 1;
        var buffer: [2048]u8 = undefined;
        var reader = s.reader(t.io, &buffer);
        var writer = s.writer(t.io, &.{});
        var server = std.http.Server.init(&reader.interface, &writer.interface);
        const request = try server.receiveHead();
        try t.expectEqual(.GET, request.head.method);
        try t.expectEqualStrings("/health?secret-test-token", request.head.target);
        try t.expect(!request.head.keep_alive);
        var headers = request.iterateHeaders();
        var matched = false;
        while (headers.next()) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "host")) matched = std.mem.eql(u8, h.value, "web.example.test:8081");
        }
        try t.expect(matched);
    }
    try dir.writeFile(t.io, .{ .sub_path = "stop", .data = "" });
    for ([_]usize{ 1, 0 }) |i| {
        if (i == 0) try t.io.sleep(.fromMilliseconds(130), .awake);
        var writer = streams[i].writer(t.io, &.{});
        try writer.interface.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
        try writer.interface.flush();
    }
}

test "rollout overlaps a spike, drains the final request and checks offline results" {
    const rollout = @import("rollout.zig");
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(t.io, .{});
    defer server.deinit(t.io);
    var future = try t.io.concurrent(serveRollout, .{ &server, tmp.dir });
    defer future.cancel(t.io) catch {};
    const url = try a.print("http://127.0.0.1:{d}/health?secret-test-token", .{server.socket.address.getPort()});
    const result = try invoke(a, tmp.dir, &.{
        cli,                "rollout", "--url",         url,    "--host",       "web.example.test:8081", "--expect-body", "ok",
        "--interval-ms",    "250",     "--duration-ms", "4000", "--timeout-ms", "1600",                  "--stop-file",   "stop",
        "--max-latency-ms", "200",
    }, 3);
    try future.await(t.io);
    var lines = std.mem.tokenizeScalar(u8, result, '\n');
    const fast = lines.next().?;
    const slow = lines.next().?;
    const first = try std.json.parseFromSliceLeaky(rollout.Sample, a, fast, .{});
    const second = try std.json.parseFromSliceLeaky(rollout.Sample, a, slow, .{});
    try t.expect(first.ok and first.index == 1 and !first.spike);
    try t.expect(second.ok and second.index == 0 and second.spike);
    try t.expect(second.elapsed_ms > 200 and second.status == 200);
    const final = lines.next().?;
    const summary = try std.json.parseFromSliceLeaky(rollout.Summary, a, final, .{});
    try t.expect(!summary.passed and summary.stop_reason == .stop_file);
    try t.expectEqual(1, summary.spikes);
    try t.expectEqual(0, summary.failures);
    try t.expectEqual(0, summary.missed_arrivals);
    try t.expectEqual(2, summary.samples);
    try t.expect(lines.next() == null);
    const path = "rollout.ndjson";
    const check = [_][]const u8{ cli, "check", path };
    try tmp.dir.writeFile(t.io, .{ .sub_path = path, .data = result });
    _ = try invoke(a, tmp.dir, &check, 3);
    _ = try invoke(a, tmp.dir, &.{ cli, "report", path, "--html", "rollout.html" }, 0);
    const html = try tmp.dir.readFileAlloc(t.io, "rollout.html", a, .limited(1024 * 1024));
    try t.expect(std.mem.indexOf(u8, html, "Latency spikes") != null);
    try t.expect(std.mem.indexOf(u8, html, try a.print("{d}", .{second.started_ms})) != null);
    // Truncated, omitted and duplicate records must not replay successfully.
    for ([_][]const u8{
        fast,
        try a.print("{s}\n{s}", .{ fast, final }),
        try a.print("{s}\n{s}\n{s}", .{ slow, slow, final }),
        try a.print("{s}\n{s}", .{ result, final }),
    }) |damaged| {
        try tmp.dir.writeFile(t.io, .{ .sub_path = path, .data = damaged });
        _ = try invoke(a, tmp.dir, &check, 1);
    }
    _ = try invoke(a, tmp.dir, &.{ cli, "rollout", "--url", url, "--stop-file", "stop" }, 2);
}

test "rollout CLI enforces request checks, failure budgets and the stop deadline" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var storage = std.heap.ArenaAllocator.init(t.allocator);
    defer storage.deinit();
    const a = storage.allocator();
    const cli = try Io.Dir.cwd().realPathFileAlloc(t.io, @import("bins").cli, a);
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(t.io, .{});
    defer server.deinit(t.io);
    var future = try t.io.concurrent(serve, .{&server});
    defer future.cancel(t.io);
    const url = try a.print("http://127.0.0.1:{d}/test", .{server.socket.address.getPort()});
    const base = [_][]const u8{ cli, "rollout", "--url", url, "--duration-ms", "55" };
    const good = base ++ .{ "--expect-status", "404", "--expect-body", "missing" };
    const ok = try invoke(a, tmp.dir, &good, 0);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ok.ndjson", .data = ok });
    _ = try invoke(a, tmp.dir, &.{ cli, "check", "ok.ndjson" }, 0);
    const deadline = try invoke(a, tmp.dir, &(good ++ .{ "--stop-file", "absent" }), 3);
    try t.expect(std.mem.indexOf(u8, deadline, "\"stop_reason\":\"deadline\"") != null);
    const failed = try invoke(a, tmp.dir, &base, 3);
    try t.expect(std.mem.indexOf(u8, failed, "\"failure\":\"status\"") != null);
    const permitted = try invoke(a, tmp.dir, &(base ++ .{ "--expect-status", "404", "--expect-body", "bad", "--max-failures", "1" }), 0);
    try t.expect(std.mem.indexOf(u8, permitted, "\"failure\":\"body\"") != null);
    _ = try invoke(a, tmp.dir, &(base ++ .{ "--max-spikes", "-1" }), 2);
    _ = try invoke(a, tmp.dir, &(base ++ .{ "--interval-ms", "0" }), 2);
    _ = try invoke(a, tmp.dir, &(base ++ .{ "--duration-ms", "20" }), 2);
    _ = try invoke(a, tmp.dir, &(base ++ .{ "--host", "x\r\nX-Extra: secret-test-token" }), 2);
}
