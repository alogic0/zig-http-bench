//! Repeatable paired HTTP benchmark and idle keep-alive driver.
//! Emits pure NDJSON records to stdout (1 JSON object per line) and human diagnostics + Markdown tables to stderr.
const std = @import("std");
const builtin = @import("builtin");
const common = @import("common.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const multipart_header = "--bench\r\nContent-Disposition: form-data; name=\"file\"; filename=\"test.csv\"\r\n\r\n";
const multipart_file: [65536]u8 = @splat('x');
const multipart_body = multipart_header ++ multipart_file ++ "\r\n--bench--\r\n";

const req_healthz_ka = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n";
const req_healthz_close = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
const req_download_1m_ka = "GET /download HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n";

const multipart_req_head = std.fmt.comptimePrint(
    "POST /upload HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\nContent-Type: multipart/form-data; boundary=bench\r\nContent-Length: {d}\r\n\r\n",
    .{multipart_body.len},
);

const SuiteFlags = struct {
    core: bool = false,
    idle: bool = false,
    sweep: bool = false,
    mixed: bool = false,
    offered: bool = false,
    edge: bool = false,
    streaming: bool = false,

    fn enableAllDefault() SuiteFlags {
        return .{ .core = true, .idle = true, .mixed = true };
    }

    fn enableFull() SuiteFlags {
        return .{
            .core = true,
            .idle = true,
            .sweep = true,
            .mixed = true,
            .offered = true,
            .edge = true,
            .streaming = true,
        };
    }

    fn parse(spec: []const u8) !SuiteFlags {
        var flags = SuiteFlags{};
        var it = std.mem.tokenizeScalar(u8, spec, ',');
        while (it.next()) |raw| {
            const tok = std.mem.trim(u8, raw, " \t");
            if (std.mem.eql(u8, tok, "all")) {
                flags.core = true;
                flags.idle = true;
                flags.mixed = true;
            } else if (std.mem.eql(u8, tok, "full")) {
                flags = enableFull();
            } else if (std.mem.eql(u8, tok, "core")) {
                flags.core = true;
            } else if (std.mem.eql(u8, tok, "idle")) {
                flags.idle = true;
            } else if (std.mem.eql(u8, tok, "sweep")) {
                flags.sweep = true;
            } else if (std.mem.eql(u8, tok, "mixed")) {
                flags.mixed = true;
            } else if (std.mem.eql(u8, tok, "offered")) {
                flags.offered = true;
            } else if (std.mem.eql(u8, tok, "edge")) {
                flags.edge = true;
            } else if (std.mem.eql(u8, tok, "streaming")) {
                flags.streaming = true;
            } else {
                return error.UnknownSuite;
            }
        }
        return flags;
    }
};

const Config = struct {
    httpz_bin: ?[]const u8 = null,
    candidate_bin: ?[]const u8 = null,
    baseline_bin: ?[]const u8 = null,
    candidate_mode: []const u8 = "web",
    candidate_scheduler: []const u8 = "threaded",
    candidate_workers: usize = 0,
    candidate_hot_wait_ms: ?u32 = null,
    candidate_stream_window: usize = 0,
    baseline_mode: []const u8 = "web",
    baseline_scheduler: []const u8 = "threaded",
    baseline_workers: usize = 0,
    baseline_streaming: bool = false,
    baseline_stream_window: usize = 0,
    stream_duration_ms: u64 = 0,
    revision: ?[]const u8 = null,
    seed: u64 = 0x2026_1226,
    pairs: usize = 3,
    pairs_set: bool = false,
    duration_ms: u64 = 2000,
    duration_set: bool = false,
    suite_spec: ?[]const u8 = null,
    offered_rate: u64 = 5000,
    offered_clients: usize = 8,
    idle_ms: u32 = 1000,
    idle_wait_ms: u32 = 100,
    idle_max_peers: usize = 120,
    max_conn: usize = 128,
    metrics: bool = false,
    quick: bool = false,
    full: bool = false,
    sustained_churn: bool = false,
};

const BuildTarget = struct {
    name: []const u8, // "httpz", "baseline", "candidate"
    bin: []const u8,
    is_httpz: bool,
    mode: []const u8,
    scheduler: []const u8,
    workers: usize = 0,
    hot_wait_ms: ?u32 = null,
    streaming: bool = false,
    stream_window: usize = 0,
};

const PhaseRecord = struct {
    record_type: []const u8 = "phase",
    revision: []const u8,
    zig_version: []const u8 = builtin.zig_version_string,
    build: []const u8,
    mode: []const u8,
    scheduler: []const u8,
    configured_workers: usize = 0,
    hot_wait_ms: ?u32 = null,
    stream_window: usize = 0,
    streaming: bool = false,
    offered_rps: u64 = 0,
    scheduled_requests: u64 = 0,
    workload: []const u8,
    phase: []const u8,
    seed: u64,
    paired_run_id: usize,
    clients: usize,
    idle_peers: usize,
    elapsed_ms: f64,
    successes: u64,
    errors_by_stage: common.ErrorsByStage,
    bytes: u64,
    rps: f64,
    latency_us: common.LatencySummary,
    server_cpu_us: u64,
    cpu_us_per_req: f64,
    client_cpu_us: u64,
    rss_kib: u64,
    peak_rss_kib: u64,
    threads: usize,
    fds: usize,
    initial_fds: usize,
    reuse_verified: bool,
    time_wait: usize,
    reused_requests: u64 = 0,
    ttfb_p50_us: u64 = 0,
    ttfb_p99_us: u64 = 0,
    cpu_us_per_gib: f64 = 0,
    idle_gap_min_ms: f64 = 0,
    idle_gap_max_ms: f64 = 0,
    premature_closes: u64 = 0,
    expired_closes: u64 = 0,
    ok: bool = true,
};

const SummaryRecord = struct {
    record_type: []const u8 = "summary",
    revision: []const u8,
    zig_version: []const u8 = builtin.zig_version_string,
    workload: []const u8,
    phase: []const u8,
    baseline_build: []const u8,
    candidate_build: []const u8,
    candidate_mode: []const u8,
    candidate_scheduler: []const u8,
    seed: u64,
    pairs_total: usize,
    valid_pairs: usize,
    baseline_failures: usize,
    candidate_failures: usize,
    rps: common.RatioStats,
    cpu_us_per_req: common.RatioStats,
    p99_us: common.RatioStats,
    ttfb_p99_us: ?common.RatioStats,
    rss_kib: common.RatioStats,
    threads: common.RatioStats,
    inconclusive: bool,
    notes: []const u8,
};

const StoredSample = struct {
    build: []const u8,
    workload: []const u8,
    phase: []const u8,
    paired_run_id: usize,
    rps: f64,
    cpu_us_per_req: f64,
    p99_us: f64,
    rss_kib: f64,
    peak_rss_kib: f64,
    threads: f64,
    fds: usize,
    initial_fds: usize,
    ttfb_p50_us: u64,
    ttfb_p99_us: f64,
    cpu_us_per_gib: f64,
    bytes: u64,
    elapsed_ms: f64,
    errors: u64,
    reuse_verified: bool,
    ok: bool,
};

const Driver = struct {
    io: Io,
    gpa: Allocator,
    cfg: Config,
    revision: []const u8,
    out: common.NdjsonStdout,
    samples: std.ArrayList(StoredSample) = .empty,
    owned_strings: std.ArrayList([]u8) = .empty,
    candidate_unexpected_errors: u64 = 0,
    baseline_errors: u64 = 0,

    fn deinit(self: *Driver) void {
        self.samples.deinit(self.gpa);
        for (self.owned_strings.items) |s| self.gpa.free(s);
        self.owned_strings.deinit(self.gpa);
    }

    fn idleStageName(self: *Driver, peers: usize) []const u8 {
        return switch (peers) {
            8 => "idle_8",
            32 => "idle_32",
            64 => "idle_64",
            120 => "idle_120",
            256 => "idle_256",
            512 => "idle_512",
            1024 => "idle_1024",
            else => blk: {
                const s = std.fmt.allocPrint(self.gpa, "idle_{d}", .{peers}) catch break :blk "idle_custom";
                self.owned_strings.append(self.gpa, s) catch {
                    self.gpa.free(s);
                    break :blk "idle_custom";
                };
                break :blk s;
            },
        };
    }

    fn emitPhase(self: *Driver, target: BuildTarget, phase: PhaseRecord) void {
        var rec = phase;
        rec.configured_workers = target.workers;
        rec.hot_wait_ms = target.hot_wait_ms;
        rec.stream_window = target.stream_window;
        rec.streaming = target.streaming;
        self.out.emit(self.gpa, rec);
        if (!std.mem.eql(u8, rec.phase, "warmup")) {
            self.samples.append(self.gpa, .{
                .build = rec.build,
                .workload = rec.workload,
                .phase = rec.phase,
                .paired_run_id = rec.paired_run_id,
                .rps = rec.rps,
                .cpu_us_per_req = rec.cpu_us_per_req,
                .p99_us = @floatFromInt(rec.latency_us.p99),
                .rss_kib = @floatFromInt(rec.rss_kib),
                .peak_rss_kib = @floatFromInt(rec.peak_rss_kib),
                .threads = @floatFromInt(rec.threads),
                .fds = rec.fds,
                .initial_fds = rec.initial_fds,
                .ttfb_p50_us = rec.ttfb_p50_us,
                .ttfb_p99_us = @floatFromInt(rec.ttfb_p99_us),
                .cpu_us_per_gib = rec.cpu_us_per_gib,
                .bytes = rec.bytes,
                .elapsed_ms = rec.elapsed_ms,
                .errors = rec.errors_by_stage.total(),
                .reuse_verified = rec.reuse_verified,
                .ok = rec.ok,
            }) catch {};
            if (!rec.ok) {
                if (std.mem.eql(u8, rec.build, "candidate")) {
                    self.candidate_unexpected_errors += @max(@as(u64, 1), rec.errors_by_stage.total());
                } else {
                    self.baseline_errors += @max(@as(u64, 1), rec.errors_by_stage.total());
                }
            }
        }
    }

    // Snapshots are cumulative per fixture and taken after timed measurements.
    // They include warmups and the connection serving the metrics request.
    fn emitMetrics(self: *Driver, target: BuildTarget, port: u16, spec: WorkloadSpec, phase: []const u8, pair: usize) !void {
        var rbuf: [8192]u8 = undefined;
        var body: [4096]u8 = undefined;
        var conn = try common.HttpConn.connect(self.io, port, &rbuf);
        defer conn.close();
        const request = "GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
        const res = conn.sendAndReceive(request, null, .{ .any_capture = &body }, false, 3000, null, 0);
        if (!res.ok or res.bytes != res.captured_len) return error.MissingMetrics;
        const metrics = try std.json.parseFromSlice(std.json.Value, self.gpa, body[0..res.captured_len], .{});
        defer metrics.deinit();
        if (metrics.value != .object or metrics.value.object.count() == 0) return error.MissingMetrics;
        self.out.emit(self.gpa, .{
            .record_type = "metrics",
            .revision = self.revision,
            .build = target.name,
            .workload = spec.name,
            .phase = phase,
            .paired_run_id = pair,
            .metrics = metrics.value,
        });
    }

    fn spawnBuild(
        self: *Driver,
        target: BuildTarget,
        idle_ms: u32,
        max_conn: usize,
        header_ms: u32,
        body_ms: u32,
        write_ms: u32,
    ) !common.ManagedServer {
        var argv: std.ArrayList([]const u8) = .empty;
        defer argv.deinit(self.gpa);

        var port_buf: [16]u8 = undefined;
        var idle_buf: [16]u8 = undefined;
        var mc_buf: [16]u8 = undefined;
        var hdr_buf: [16]u8 = undefined;
        var body_buf: [16]u8 = undefined;
        var wr_buf: [16]u8 = undefined;
        var wk_buf: [16]u8 = undefined;
        var hot_buf: [16]u8 = undefined;
        var win_buf: [16]u8 = undefined;

        const chosen_port: u16 = if (target.is_httpz) try common.pickFreePort(self.io) else 0;
        const port_str = std.fmt.bufPrint(&port_buf, "{d}", .{chosen_port}) catch unreachable;
        const idle_str = std.fmt.bufPrint(&idle_buf, "{d}", .{idle_ms}) catch unreachable;

        try argv.append(self.gpa, target.bin);
        try argv.append(self.gpa, "--port");
        try argv.append(self.gpa, port_str);
        try argv.append(self.gpa, "--idle-ms");
        try argv.append(self.gpa, idle_str);

        if (target.is_httpz) {
            const req_ms = @max(header_ms, body_ms);
            const req_str = std.fmt.bufPrint(&hdr_buf, "{d}", .{req_ms}) catch unreachable;
            try argv.append(self.gpa, "--threads");
            try argv.append(self.gpa, "32");
            try argv.append(self.gpa, "--request-ms");
            try argv.append(self.gpa, req_str);
            try argv.append(self.gpa, "--max-conn");
            try argv.append(self.gpa, "8192");
            return common.ManagedServer.spawn(self.io, self.gpa, argv.items, chosen_port, true);
        } else {
            const mc_str = std.fmt.bufPrint(&mc_buf, "{d}", .{max_conn}) catch unreachable;
            const hdr_str = std.fmt.bufPrint(&hdr_buf, "{d}", .{header_ms}) catch unreachable;
            const body_str = std.fmt.bufPrint(&body_buf, "{d}", .{body_ms}) catch unreachable;
            const wr_str = std.fmt.bufPrint(&wr_buf, "{d}", .{write_ms}) catch unreachable;
            try argv.append(self.gpa, "--mode");
            try argv.append(self.gpa, target.mode);
            try argv.append(self.gpa, "--scheduler");
            try argv.append(self.gpa, target.scheduler);
            try argv.append(self.gpa, "--max-conn");
            try argv.append(self.gpa, mc_str);
            try argv.append(self.gpa, "--header-ms");
            try argv.append(self.gpa, hdr_str);
            try argv.append(self.gpa, "--body-ms");
            try argv.append(self.gpa, body_str);
            try argv.append(self.gpa, "--write-ms");
            try argv.append(self.gpa, wr_str);
            if (target.workers > 0) {
                const wk_str = std.fmt.bufPrint(&wk_buf, "{d}", .{target.workers}) catch unreachable;
                try argv.append(self.gpa, "--workers");
                try argv.append(self.gpa, wk_str);
            }
            if (target.hot_wait_ms) |ms| {
                try argv.append(self.gpa, "--hot-wait-ms");
                try argv.append(self.gpa, try std.fmt.bufPrint(&hot_buf, "{d}", .{ms}));
            }
            if (target.stream_window > 0) {
                const win_str = std.fmt.bufPrint(&win_buf, "{d}", .{target.stream_window}) catch unreachable;
                try argv.append(self.gpa, "--stream-window");
                try argv.append(self.gpa, win_str);
            }
            if (self.cfg.metrics) {
                try argv.append(self.gpa, "--metrics");
                try argv.append(self.gpa, "1");
            }
            return common.ManagedServer.spawn(self.io, self.gpa, argv.items, null, false);
        }
    }
};

// ============================================================================
// Concurrent Load Runner (steady time-bounded, fixed-count, or offered-rate)
// ============================================================================

const WorkloadSpec = struct {
    name: []const u8,
    req_headers: []const u8,
    req_body: ?[]const u8 = null,
    expected: common.ExpectedBody,
    keep_alive: bool = true,
    timeout_ms: u32 = 5000,
    slow_read_delay_ms: u32 = 0,
};

// Arrival i belongs to client i % clients. Compute its time directly to avoid
// accumulating rounding error at rates that do not divide one second.
const Offered = struct {
    fn count(rate: u64, duration_ms: u64) !usize {
        if (rate == 0 or duration_ms == 0) return error.InvalidArgument;
        const n = (@as(u128, rate) * duration_ms + 999) / 1000;
        return std.math.cast(usize, n) orelse error.InvalidArgument;
    }

    fn share(total: usize, clients: usize, index: usize) usize {
        return total / clients + @as(usize, @intFromBool(index < total % clients));
    }

    fn offset(rate: u64, index: usize) i96 {
        return @intCast(@as(u128, index) * std.time.ns_per_s / rate);
    }
};

test "offered arrivals cover the interval exactly once across uneven clients" {
    const t = std.testing;
    const total = try Offered.count(5000, 3000);
    try t.expectEqual(15000, total);
    var sent: usize = 0;
    for (0..128) |i| {
        const n = Offered.share(total, 128, i);
        try t.expectEqual(@as(usize, if (i < 24) 118 else 117), n);
        sent += n;
    }
    try t.expectEqual(total, sent);
    try t.expectEqual(0, Offered.share(1, 128, 1));
    try t.expectEqual(2, try Offered.count(3, 500));
    try t.expectEqual(std.time.ns_per_s, Offered.offset(3, 3));
    try t.expectError(error.InvalidArgument, Offered.count(0, 100));
    try t.expectError(error.InvalidArgument, Offered.count(std.math.maxInt(u64), 2000));
}

const WorkerConfig = struct {
    io: Io,
    gpa: Allocator,
    port: u16,
    spec: WorkloadSpec,
    stop_flag: *std.atomic.Value(bool),
    fixed_requests: ?usize = null, // if non-null, run exact count instead of waiting for stop_flag
    offered_rate: u64 = 0,
    start_gate: ?*Io.Event = null,
    start_ts: Io.Timestamp,
    worker_index: usize,
    total_workers: usize,

    // outputs
    successes: u64 = 0,
    reused_requests: u64 = 0,
    bytes: u64 = 0,
    errors: common.ErrorsByStage = .{},
    lat: common.LatencyRecorder = .{},
    ttfb: common.LatencyRecorder = .{},
    first_err_detail: []const u8 = "",

    fn recordError(self: *WorkerConfig, stage: common.FailStage, detail: []const u8) void {
        if (self.first_err_detail.len == 0) self.first_err_detail = detail;
        switch (stage) {
            .connect => self.errors.connect += 1,
            .write => self.errors.write += 1,
            .read_head => self.errors.read_head += 1,
            .status => self.errors.status += 1,
            .body => self.errors.body += 1,
            .reuse => self.errors.reuse += 1,
            .timeout => self.errors.timeout += 1,
        }
    }

    fn run(self: *WorkerConfig) void {
        const rbuf = self.gpa.alloc(u8, 64 * 1024) catch {
            self.errors.connect += 1;
            return;
        };
        defer self.gpa.free(rbuf);

        var conn_opt: ?common.HttpConn = null;
        defer if (conn_opt) |*c| c.close();

        var req_idx: usize = 0;
        if (self.start_gate) |gate| gate.waitUncancelable(self.io);

        while (true) {
            if (self.fixed_requests) |limit| {
                if (req_idx >= limit) break;
            } else {
                if (self.stop_flag.load(.acquire)) break;
            }

            var request_start: ?Io.Timestamp = null;
            if (self.offered_rate > 0) {
                // Finish in-flight requests but never drain an unbounded backlog.
                // A shortfall invalidates the phase even without socket errors.
                if (self.stop_flag.load(.acquire)) break;
                const arrival = self.worker_index + req_idx * self.total_workers;
                const target_ns = self.start_ts.nanoseconds + Offered.offset(self.offered_rate, arrival);
                request_start = .{ .nanoseconds = target_ns };
                const now = Io.Timestamp.now(self.io, .awake);
                if (now.nanoseconds < target_ns) {
                    const wait_ns = target_ns - now.nanoseconds;
                    self.io.sleep(.fromNanoseconds(wait_ns), .awake) catch {};
                }
            }
            req_idx += 1;

            var expect_reuse = false;
            if (self.spec.keep_alive) {
                if (conn_opt == null) {
                    conn_opt = common.HttpConn.connect(self.io, self.port, rbuf) catch {
                        self.recordError(.connect, "connect_failed");
                        if (self.fixed_requests == null) self.io.sleep(.fromMilliseconds(2), .awake) catch {};
                        continue;
                    };
                } else {
                    expect_reuse = true;
                }
            } else {
                if (conn_opt) |*c| {
                    c.close();
                    conn_opt = null;
                }
                // Churn includes the dial. Offered load already includes it
                // through the earlier scheduled arrival.
                if (request_start == null) request_start = Io.Timestamp.now(self.io, .awake);
                conn_opt = common.HttpConn.connect(self.io, self.port, rbuf) catch {
                    self.recordError(.connect, "churn_connect_failed");
                    continue;
                };
            }

            const conn = &conn_opt.?;
            const res = conn.sendAndReceive(
                self.spec.req_headers,
                self.spec.req_body,
                self.spec.expected,
                expect_reuse,
                self.spec.timeout_ms,
                request_start,
                self.spec.slow_read_delay_ms,
            );
            if (res.ok) {
                self.successes += 1;
                if (res.reused) self.reused_requests += 1;
                self.bytes += res.bytes;
                self.lat.record(self.gpa, res.total_us);
                self.ttfb.record(self.gpa, res.ttfb_us);
                if (!self.spec.keep_alive or res.server_closed) {
                    if (self.spec.keep_alive and res.server_closed) {
                        // Server closed a keep-alive connection unexpectedly!
                        self.recordError(.reuse, "unexpected_connection_close_header");
                    }
                    conn.close();
                    conn_opt = null;
                }
            } else {
                self.recordError(res.fail_stage orelse .read_head, res.fail_detail);
                conn.close();
                conn_opt = null;
            }
        }
    }
};

test "churn measures dial once, preserves scheduled time and skips failed dials" {
    const t = std.testing;
    var server = try common.ManagedServer.spawn(t.io, t.allocator, &.{ @import("test_bins").fixture, "--port", "0" }, null, false);
    defer server.stop(t.io);

    // Advance the worker clock by precisely 37 ms per connect. Requests still
    // travel over loopback, but scheduler jitter cannot change the samples.
    const Clock = struct {
        threadlocal var current: Io.Timestamp = undefined;

        fn now(_: ?*anyopaque, _: Io.Clock) Io.Timestamp {
            return current;
        }

        fn connect(ctx: ?*anyopaque, address: *const Io.net.IpAddress, options: Io.net.IpAddress.ConnectOptions) Io.net.IpAddress.ConnectError!Io.net.Socket {
            current.nanoseconds += 37 * std.time.ns_per_ms;
            if (address.getPort() == 0) return error.ConnectionRefused;
            return std.testing.io.vtable.netConnectIp(ctx, address, options);
        }
    };
    var vtable = t.io.vtable.*;
    vtable.now = Clock.now;
    vtable.netConnectIp = Clock.connect;
    var io = t.io;
    io.vtable = &vtable;
    var stop = std.atomic.Value(bool).init(false);
    const Case = struct {
        keep_alive: bool = false,
        scheduled: bool = false,
        fail: bool = false,
        expected: []const u64,
    };
    for ([_]Case{
        .{ .expected = &.{ 37_000, 37_000 } },
        // The arrivals were scheduled 4 ms and 3 ms before the first dial.
        .{ .scheduled = true, .expected = &.{ 41_000, 77_000 } },
        .{ .keep_alive = true, .expected = &.{ 0, 0 } },
        .{ .fail = true, .expected = &.{} },
    }) |case| {
        Clock.current = Io.Timestamp.now(t.io, .awake);
        var worker = WorkerConfig{
            .io = io,
            .gpa = t.allocator,
            .port = if (case.fail) 0 else server.port,
            .spec = .{
                .name = "test",
                .req_headers = if (case.keep_alive) req_healthz_ka else req_healthz_close,
                .expected = .{ .exact = "{\"status\":\"ok\"}" },
                .keep_alive = case.keep_alive,
            },
            .stop_flag = &stop,
            .fixed_requests = 2,
            .offered_rate = if (case.scheduled) 1000 else 0,
            .start_ts = .{ .nanoseconds = Clock.current.nanoseconds - 4 * std.time.ns_per_ms },
            .worker_index = 0,
            .total_workers = 1,
        };
        defer worker.lat.deinit(t.allocator);
        defer worker.ttfb.deinit(t.allocator);
        worker.run();
        try t.expectEqual(case.expected.len, worker.successes);
        try t.expectEqual(@as(u64, if (case.fail) 2 else 0), worker.errors.connect);
        try t.expectEqual(worker.errors.connect, worker.errors.total());
        try t.expectEqual(@as(u64, @intFromBool(case.keep_alive)), worker.reused_requests);
        try t.expectEqualSlices(u64, case.expected, worker.ttfb.samples.items);
        try t.expectEqualSlices(u64, case.expected, worker.lat.samples.items);
    }
}

fn runWorkloadPhase(
    driver: *Driver,
    target: BuildTarget,
    server: *common.ManagedServer,
    spec: WorkloadSpec,
    phase_name: []const u8,
    paired_run_id: usize,
    clients: usize,
    idle_peers: usize,
    duration_ms: ?u64,
    fixed_per_client: ?usize,
    offered_rps_total: u64,
) PhaseRecord {
    const io = driver.io;
    const gpa = driver.gpa;

    const workers = gpa.alloc(WorkerConfig, clients) catch unreachable;
    defer {
        for (workers) |*w| {
            w.lat.deinit(gpa);
            w.ttfb.deinit(gpa);
        }
        gpa.free(workers);
    }

    var stop_flag = std.atomic.Value(bool).init(false);
    const before_srv = common.readProcStat(io, gpa, server.pid);
    var before_cli_cpu = common.readSelfCpuUs();
    var start_ts = Io.Timestamp.now(io, .awake);
    var start_gate: Io.Event = .unset;
    const scheduled = if (offered_rps_total == 0) 0 else Offered.count(offered_rps_total, duration_ms.?) catch unreachable; // validated at startup

    var group: Io.Group = .init;
    for (workers, 0..) |*w, i| {
        w.* = .{
            .io = io,
            .gpa = gpa,
            .port = server.port,
            .spec = spec,
            .stop_flag = &stop_flag,
            .fixed_requests = if (scheduled > 0) Offered.share(scheduled, clients, i) else fixed_per_client,
            .offered_rate = offered_rps_total,
            .start_gate = if (scheduled > 0) &start_gate else null,
            .start_ts = start_ts,
            .worker_index = i,
            .total_workers = clients,
        };
        group.concurrent(io, WorkerConfig.run, .{w}) catch {
            w.errors.connect += 1;
        };
    }

    if (scheduled > 0) {
        before_cli_cpu = common.readSelfCpuUs();
        start_ts = Io.Timestamp.now(io, .awake);
        for (workers) |*w| w.start_ts = start_ts;
        start_gate.set(io);
    }
    if (duration_ms) |dur| {
        io.sleep(.fromMilliseconds(@intCast(dur)), .awake) catch {};
        stop_flag.store(true, .release);
    }

    group.await(io) catch {};
    const end_ts = Io.Timestamp.now(io, .awake);
    const after_cli_cpu = common.readSelfCpuUs();

    // Brief settle matching CleanLeads harness before sampling server CPU/RSS/FDs.
    io.sleep(.fromMilliseconds(100), .awake) catch {};
    const after_srv = common.readProcStat(io, gpa, server.pid);
    const tw = common.countTimeWait(io, gpa);

    var total_ok: u64 = 0;
    var total_reused: u64 = 0;
    var total_bytes: u64 = 0;
    var total_errs: common.ErrorsByStage = .{};
    var merged_lat: common.LatencyRecorder = .{};
    defer merged_lat.deinit(gpa);
    var merged_ttfb: common.LatencyRecorder = .{};
    defer merged_ttfb.deinit(gpa);

    var first_err: []const u8 = "";
    for (workers) |*w| {
        total_ok += w.successes;
        total_reused += w.reused_requests;
        total_bytes += w.bytes;
        total_errs.add(w.errors);
        merged_lat.mergeFrom(gpa, &w.lat);
        merged_ttfb.mergeFrom(gpa, &w.ttfb);
        if (first_err.len == 0 and w.first_err_detail.len > 0) first_err = w.first_err_detail;
    }

    const elapsed_ns = @max(@as(i96, 1), start_ts.durationTo(end_ts).toNanoseconds());
    const elapsed_ms = @as(f64, @floatFromInt(elapsed_ns)) / 1_000_000.0;
    const elapsed_s = elapsed_ms / 1000.0;
    const rps = if (elapsed_s > 0) @as(f64, @floatFromInt(total_ok)) / elapsed_s else 0;
    const srv_cpu_us = after_srv.cpu_us -| before_srv.cpu_us;
    const cli_cpu_us = after_cli_cpu -| before_cli_cpu;
    const cpu_per_req = if (total_ok > 0) @as(f64, @floatFromInt(srv_cpu_us)) / @as(f64, @floatFromInt(total_ok)) else 0;
    const gib = @as(f64, @floatFromInt(total_bytes)) / (1024.0 * 1024.0 * 1024.0);
    const cpu_per_gib = if (gib > 0) @as(f64, @floatFromInt(srv_cpu_us)) / gib else 0;

    const lat_sum = merged_lat.summarize();
    const ttfb_sum = merged_ttfb.summarize();

    const reuse_ok = if (spec.keep_alive and total_ok > clients)
        (total_reused > 0 and total_errs.reuse == 0)
    else
        (total_errs.reuse == 0);

    var is_ok = total_errs.total() == 0 and total_ok > 0 and (!spec.keep_alive or reuse_ok) and
        (scheduled == 0 or total_ok == scheduled);
    if (scheduled > 0 and total_ok != scheduled and first_err.len == 0) first_err = "missed_offered_load";
    if (driver.cfg.metrics and !target.is_httpz and !std.mem.eql(u8, phase_name, "warmup")) {
        driver.emitMetrics(target, server.port, spec, phase_name, paired_run_id) catch |err| {
            is_ok = false;
            if (first_err.len == 0) first_err = @errorName(err);
        };
    }

    if (!is_ok) {
        common.logStderr(io, "[warn] build={s} workload={s} phase={s} pair={d} ok={d} errs={d} detail={s}\n", .{
            target.name, spec.name, phase_name, paired_run_id, total_ok, total_errs.total(), first_err,
        });
    }

    return .{
        .revision = driver.revision,
        .build = target.name,
        .mode = target.mode,
        .scheduler = target.scheduler,
        .offered_rps = offered_rps_total,
        .scheduled_requests = scheduled,
        .workload = spec.name,
        .phase = phase_name,
        .seed = driver.cfg.seed,
        .paired_run_id = paired_run_id,
        .clients = clients,
        .idle_peers = idle_peers,
        .elapsed_ms = elapsed_ms,
        .successes = total_ok,
        .errors_by_stage = total_errs,
        .bytes = total_bytes,
        .rps = rps,
        .latency_us = lat_sum,
        .server_cpu_us = srv_cpu_us,
        .cpu_us_per_req = cpu_per_req,
        .client_cpu_us = cli_cpu_us,
        .rss_kib = after_srv.rss_kib,
        .peak_rss_kib = after_srv.peak_rss_kib,
        .threads = after_srv.threads,
        .fds = after_srv.fds,
        .initial_fds = server.initial_stat.fds,
        .reuse_verified = reuse_ok,
        .time_wait = tw,
        .reused_requests = total_reused,
        .ttfb_p50_us = ttfb_sum.p50,
        .ttfb_p99_us = ttfb_sum.p99,
        .cpu_us_per_gib = cpu_per_gib,
        .ok = is_ok,
    };
}

// ============================================================================
// Suites
// ============================================================================

fn emitSpawnFailure(driver: *Driver, target: BuildTarget, workload: []const u8, phase: []const u8, pair_id: usize, err: anyerror) void {
    common.logStderr(driver.io, "[error] failed to spawn build={s} for workload={s}: {s}\n", .{ target.name, workload, @errorName(err) });
    driver.emitPhase(target, .{
        .revision = driver.revision,
        .build = target.name,
        .mode = target.mode,
        .scheduler = target.scheduler,
        .workload = workload,
        .phase = phase,
        .seed = driver.cfg.seed,
        .paired_run_id = pair_id,
        .clients = 0,
        .idle_peers = 0,
        .elapsed_ms = 0,
        .successes = 0,
        .errors_by_stage = .{ .connect = 1 },
        .bytes = 0,
        .rps = 0,
        .latency_us = .{},
        .server_cpu_us = 0,
        .cpu_us_per_req = 0,
        .client_cpu_us = 0,
        .rss_kib = 0,
        .peak_rss_kib = 0,
        .threads = 0,
        .fds = 0,
        .initial_fds = 0,
        .reuse_verified = false,
        .time_wait = common.countTimeWait(driver.io, driver.gpa),
        .ok = false,
    });
}

fn runCoreSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const dur = driver.cfg.duration_ms;
    const warmup_per_client: usize = if (driver.cfg.quick) 10 else 25;

    // 1. Steady keep-alive workloads share one fresh server per build/pair (matching CleanLeads harness).
    {
        var srv = driver.spawnBuild(target, driver.cfg.idle_ms, driver.cfg.max_conn, 5000, 5000, 10000) catch |err| {
            emitSpawnFailure(driver, target, "json", "measure", pair_id, err);
            return;
        };
        defer srv.stop(driver.io);

        const core_specs = [_]WorkloadSpec{
            .{
                .name = "json",
                .req_headers = req_healthz_ka,
                .expected = .{ .exact = "{\"status\":\"ok\"}" },
                .keep_alive = true,
            },
            .{
                .name = "multipart",
                .req_headers = multipart_req_head,
                .req_body = multipart_body,
                .expected = .{ .exact = "ok" },
                .keep_alive = true,
            },
            .{
                .name = "download",
                .req_headers = req_download_1m_ka,
                .expected = .{ .repeat_byte = .{ .byte = 'x', .len = 1024 * 1024 } },
                .keep_alive = true,
                .timeout_ms = 10000,
            },
        };

        for (core_specs) |spec| {
            const warm = runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, 8, 0, null, warmup_per_client, 0);
            driver.emitPhase(target, warm);
            const meas = runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, 8, 0, dur, null, 0);
            driver.emitPhase(target, meas);
        }
    }

    // 2. Short fresh-port churn trial on a fresh server instance to prevent TIME_WAIT carryover.
    {
        var srv = driver.spawnBuild(target, driver.cfg.idle_ms, driver.cfg.max_conn, 5000, 5000, 10000) catch |err| {
            emitSpawnFailure(driver, target, "churn", "measure", pair_id, err);
            return;
        };
        defer srv.stop(driver.io);

        const churn_spec = WorkloadSpec{
            .name = "churn",
            .req_headers = req_healthz_close,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = false,
        };
        const churn_warm: usize = if (driver.cfg.quick) 10 else 20;
        const churn_per_client: usize = if (driver.cfg.quick) 100 else if (driver.cfg.full) 600 else 300;
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, churn_spec, "warmup", pair_id, 8, 0, null, churn_warm, 0));
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, churn_spec, "measure", pair_id, 8, 0, null, churn_per_client, 0));
    }

    // 3. Separately reported sustained churn test when --full or --sustained-churn is requested.
    if (driver.cfg.full or driver.cfg.sustained_churn) {
        var srv = driver.spawnBuild(target, driver.cfg.idle_ms, driver.cfg.max_conn, 5000, 5000, 10000) catch |err| {
            emitSpawnFailure(driver, target, "churn_sustained", "measure", pair_id, err);
            return;
        };
        defer srv.stop(driver.io);

        const sust_spec = WorkloadSpec{
            .name = "churn_sustained",
            .req_headers = req_healthz_close,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = false,
        };
        const sust_dur: u64 = if (driver.cfg.quick) 500 else 5000;
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, sust_spec, "measure", pair_id, 8, 0, sust_dur, null, 0));
    }
}

fn runIdleProbeForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const io = driver.io;
    const gpa = driver.gpa;
    const max_peers = driver.cfg.idle_max_peers;
    const srv_max_conn = @max(driver.cfg.max_conn, max_peers + 8);

    var srv = driver.spawnBuild(target, driver.cfg.idle_ms, srv_max_conn, 5000, 5000, 10000) catch |err| {
        emitSpawnFailure(driver, target, "idle_probe", "fresh", pair_id, err);
        return;
    };
    defer srv.stop(io);

    // Stage 0: Fresh (0 peers, zero connections ever opened).
    const fresh_stat = common.readProcStat(io, gpa, srv.pid);
    driver.emitPhase(target, .{
        .revision = driver.revision,
        .build = target.name,
        .mode = target.mode,
        .scheduler = target.scheduler,
        .workload = "idle_probe",
        .phase = "fresh",
        .seed = driver.cfg.seed,
        .paired_run_id = pair_id,
        .clients = 0,
        .idle_peers = 0,
        .elapsed_ms = 0,
        .successes = 0,
        .errors_by_stage = .{},
        .bytes = 0,
        .rps = 0,
        .latency_us = .{},
        .server_cpu_us = 0,
        .cpu_us_per_req = 0,
        .client_cpu_us = 0,
        .rss_kib = fresh_stat.rss_kib,
        .peak_rss_kib = fresh_stat.peak_rss_kib,
        .threads = fresh_stat.threads,
        .fds = fresh_stat.fds,
        .initial_fds = srv.initial_stat.fds,
        .reuse_verified = true,
        .time_wait = common.countTimeWait(io, gpa),
        .ok = fresh_stat.alive,
    });

    var conns = gpa.alloc(common.HttpConn, max_peers) catch return;
    defer gpa.free(conns);
    var bufs = gpa.alloc([2048]u8, max_peers) catch return;
    defer gpa.free(bufs);
    var open_count: usize = 0;
    defer for (conns[0..open_count]) |*c| c.close();

    const StageSpec = struct { peers: usize, name: []const u8 };
    const preset_peers = [_]usize{ 8, 32, 64, 120, 256, 512, 1024 };
    var stages: std.ArrayList(StageSpec) = .empty;
    defer stages.deinit(gpa);
    for (preset_peers) |p| {
        if (p <= max_peers) {
            stages.append(gpa, .{ .peers = p, .name = driver.idleStageName(p) }) catch return;
        }
    }
    if (max_peers > 0 and (stages.items.len == 0 or stages.items[stages.items.len - 1].peers != max_peers)) {
        stages.append(gpa, .{ .peers = max_peers, .name = driver.idleStageName(max_peers) }) catch return;
    }

    for (stages.items) |stage| {
        const stage_start = Io.Timestamp.now(io, .awake);
        const before_srv = common.readProcStat(io, gpa, srv.pid);
        const before_cli = common.readSelfCpuUs();

        var errs: common.ErrorsByStage = .{};
        var successes: u64 = 0;
        var bytes: u64 = 0;
        var reused: u64 = 0;
        var premature_closes: u64 = 0;
        var expired_closes: u64 = 0;
        var min_gap_ms: f64 = 1e9;
        var max_gap_ms: f64 = 0;
        var lat: common.LatencyRecorder = .{};
        defer lat.deinit(gpa);

        // Open new sockets up to stage.peers and verify initial 200 + {"status":"ok"}.
        while (open_count < stage.peers) {
            const idx = open_count;
            conns[idx] = common.HttpConn.connect(io, srv.port, &bufs[idx]) catch {
                errs.connect += 1;
                break;
            };
            open_count += 1;
            const res = conns[idx].sendAndReceive(
                req_healthz_ka,
                null,
                .{ .exact = "{\"status\":\"ok\"}" },
                false,
                5000,
                null,
                0,
            );
            if (res.ok) {
                successes += 1;
                bytes += res.bytes;
                lat.record(gpa, res.total_us);
            } else {
                switch (res.fail_stage orelse .read_head) {
                    .connect => errs.connect += 1,
                    .write => errs.write += 1,
                    .read_head => errs.read_head += 1,
                    .status => errs.status += 1,
                    .body => errs.body += 1,
                    .reuse => errs.reuse += 1,
                    .timeout => errs.timeout += 1,
                }
            }
        }

        // Wait idle_wait_ms (default 100ms) and sample server memory/threads/fds at steady idle.
        io.sleep(.fromMilliseconds(driver.cfg.idle_wait_ms), .awake) catch {};
        const idle_stat = common.readProcStat(io, gpa, srv.pid);

        // Reuse EVERY open socket, timestamping gap between last response end and next request start.
        for (conns[0..open_count], 0..) |*c, idx| {
            const next_start = Io.Timestamp.now(io, .awake);
            const gap_ns = if (c.last_done_ns > 0) next_start.nanoseconds - c.last_done_ns else 0;
            const gap_ms = @as(f64, @floatFromInt(@max(@as(i96, 0), gap_ns))) / 1_000_000.0;
            if (gap_ms < min_gap_ms) min_gap_ms = gap_ms;
            if (gap_ms > max_gap_ms) max_gap_ms = gap_ms;

            const res = c.sendAndReceive(
                req_healthz_ka,
                null,
                .{ .exact = "{\"status\":\"ok\"}" },
                true,
                5000,
                null,
                0,
            );
            if (res.ok) {
                successes += 1;
                reused += 1;
                bytes += res.bytes;
                lat.record(gpa, res.total_us);
            } else {
                const limit_f: f64 = @floatFromInt(driver.cfg.idle_ms);
                const is_expired = (driver.cfg.idle_ms > 0 and gap_ms >= limit_f);
                if (is_expired) {
                    expired_closes += 1;
                    errs.timeout += 1;
                } else {
                    premature_closes += 1;
                    errs.reuse += 1;
                }
                if (premature_closes + expired_closes <= 3) {
                    common.logStderr(io, "[idle_probe] build={s} stage={s} sock={d} reuse failed ({s}): gap_ms={d:.2} idle_limit_ms={d} classification={s}\n", .{
                        target.name,
                        stage.name,
                        idx,
                        res.fail_detail,
                        gap_ms,
                        driver.cfg.idle_ms,
                        if (is_expired) "expected_idle_expiration" else "premature_close",
                    });
                }
                // Reconnect so subsequent stages still measure requested peer count accurately
                // while retaining this stage's recorded reuse failure.
                c.close();
                if (common.HttpConn.connect(io, srv.port, &bufs[idx])) |new_c| {
                    c.* = new_c;
                    _ = c.sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 5000, null, 0);
                } else |_| {}
            }
        }

        const stage_end = Io.Timestamp.now(io, .awake);
        const after_srv = common.readProcStat(io, gpa, srv.pid);
        const after_cli = common.readSelfCpuUs();
        const elapsed_ms = @as(f64, @floatFromInt(@max(@as(i96, 1), stage_start.durationTo(stage_end).toNanoseconds()))) / 1_000_000.0;
        const srv_cpu_us = after_srv.cpu_us -| before_srv.cpu_us;
        const reuse_ok = (reused == open_count and errs.total() == 0);

        driver.emitPhase(target, .{
            .revision = driver.revision,
            .build = target.name,
            .mode = target.mode,
            .scheduler = target.scheduler,
            .workload = "idle_probe",
            .phase = stage.name,
            .seed = driver.cfg.seed,
            .paired_run_id = pair_id,
            .clients = 1,
            .idle_peers = open_count,
            .elapsed_ms = elapsed_ms,
            .successes = successes,
            .errors_by_stage = errs,
            .bytes = bytes,
            .rps = if (elapsed_ms > 0) @as(f64, @floatFromInt(successes)) / (elapsed_ms / 1000.0) else 0,
            .latency_us = lat.summarize(),
            .server_cpu_us = srv_cpu_us,
            .cpu_us_per_req = if (successes > 0) @as(f64, @floatFromInt(srv_cpu_us)) / @as(f64, @floatFromInt(successes)) else 0,
            .client_cpu_us = after_cli -| before_cli,
            .rss_kib = idle_stat.rss_kib,
            .peak_rss_kib = idle_stat.peak_rss_kib,
            .threads = idle_stat.threads,
            .fds = idle_stat.fds,
            .initial_fds = srv.initial_stat.fds,
            .reuse_verified = reuse_ok,
            .time_wait = common.countTimeWait(io, gpa),
            .reused_requests = reused,
            .idle_gap_min_ms = if (min_gap_ms < 1e8) min_gap_ms else 0,
            .idle_gap_max_ms = max_gap_ms,
            .premature_closes = premature_closes,
            .expired_closes = expired_closes,
            .ok = reuse_ok and idle_stat.alive,
        });
    }

    // Close all peers and sample 2s after disconnect (recreates Table 2 "2 s after disconnect").
    for (conns[0..open_count]) |*c| c.close();
    open_count = 0;
    io.sleep(.fromSeconds(2), .awake) catch {};
    const drained_stat = common.readProcStat(io, gpa, srv.pid);
    driver.emitPhase(target, .{
        .revision = driver.revision,
        .build = target.name,
        .mode = target.mode,
        .scheduler = target.scheduler,
        .workload = "idle_probe",
        .phase = "drained",
        .seed = driver.cfg.seed,
        .paired_run_id = pair_id,
        .clients = 0,
        .idle_peers = 0,
        .elapsed_ms = 2000.0,
        .successes = 0,
        .errors_by_stage = .{},
        .bytes = 0,
        .rps = 0,
        .latency_us = .{},
        .server_cpu_us = 0,
        .cpu_us_per_req = 0,
        .client_cpu_us = 0,
        .rss_kib = drained_stat.rss_kib,
        .peak_rss_kib = drained_stat.peak_rss_kib,
        .threads = drained_stat.threads,
        .fds = drained_stat.fds,
        .initial_fds = srv.initial_stat.fds,
        .reuse_verified = true,
        .time_wait = common.countTimeWait(io, gpa),
        .ok = drained_stat.alive and drained_stat.fds <= srv.initial_stat.fds + 2,
    });
}

fn runSweepSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const levels = [_]struct { c: usize, phase: []const u8 }{
        .{ .c = 1, .phase = "c1" },
        .{ .c = 8, .phase = "c8" },
        .{ .c = 32, .phase = "c32" },
        .{ .c = 128, .phase = "c128" },
    };
    const srv_max_conn = @max(driver.cfg.max_conn, 160);
    var srv = driver.spawnBuild(target, 5000, srv_max_conn, 5000, 5000, 10000) catch |err| {
        emitSpawnFailure(driver, target, "sweep_json", "c1", pair_id, err);
        return;
    };
    defer srv.stop(driver.io);

    const spec = WorkloadSpec{
        .name = "sweep_json",
        .req_headers = req_healthz_ka,
        .expected = .{ .exact = "{\"status\":\"ok\"}" },
        .keep_alive = true,
    };
    const dur: u64 = if (driver.cfg.quick) 400 else @min(driver.cfg.duration_ms, 5000);
    for (levels) |lvl| {
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, lvl.c, 0, null, 5, 0));
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, lvl.phase, pair_id, lvl.c, 0, dur, null, 0));
    }
}

fn runMixedSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const io = driver.io;
    const gpa = driver.gpa;
    const idle_n: usize = 120;
    const active_n: usize = 8;
    const dur: u64 = if (driver.cfg.quick) 600 else @min(driver.cfg.duration_ms, 10000);
    // Idle limit exceeds active burst duration so 120 idle sockets remain open and reusable.
    const idle_limit_ms: u32 = @intCast(dur + 8000);
    const srv_max_conn = @max(driver.cfg.max_conn, idle_n + active_n);

    var srv = driver.spawnBuild(target, idle_limit_ms, srv_max_conn, 5000, 5000, 10000) catch |err| {
        emitSpawnFailure(driver, target, "mixed_120_8", "measure", pair_id, err);
        return;
    };
    defer srv.stop(io);

    var idle_conns = gpa.alloc(common.HttpConn, idle_n) catch return;
    defer gpa.free(idle_conns);
    var idle_bufs = gpa.alloc([2048]u8, idle_n) catch return;
    defer gpa.free(idle_bufs);
    var opened: usize = 0;
    defer for (idle_conns[0..opened]) |*c| c.close();

    var setup_errs: common.ErrorsByStage = .{};
    for (0..idle_n) |i| {
        idle_conns[i] = common.HttpConn.connect(io, srv.port, &idle_bufs[i]) catch {
            setup_errs.connect += 1;
            break;
        };
        opened += 1;
        const r = idle_conns[i].sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 5000, null, 0);
        if (!r.ok) setup_errs.read_head += 1;
    }

    const spec = WorkloadSpec{
        .name = "mixed_120_8",
        .req_headers = req_healthz_ka,
        .expected = .{ .exact = "{\"status\":\"ok\"}" },
        .keep_alive = true,
    };

    var rec = runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, active_n, opened, dur, null, 0);
    rec.errors_by_stage.add(setup_errs);

    // Verify all 120 idle peers stayed alive & reusable after the 8-client active burst!
    var idle_reused: u64 = 0;
    var idle_premature: u64 = 0;
    for (idle_conns[0..opened]) |*c| {
        const r = c.sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, true, 5000, null, 0);
        if (r.ok) {
            idle_reused += 1;
        } else {
            idle_premature += 1;
            rec.errors_by_stage.reuse += 1;
        }
    }
    rec.premature_closes = idle_premature;
    rec.reuse_verified = rec.reuse_verified and (idle_reused == opened);
    rec.ok = rec.errors_by_stage.total() == 0 and rec.reuse_verified and opened == idle_n;
    driver.emitPhase(target, rec);
}

fn runOfferedSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const dur: u64 = if (driver.cfg.quick) 500 else driver.cfg.duration_ms;
    const clients = driver.cfg.offered_clients;
    const max_conn = @max(driver.cfg.max_conn, clients + 32);

    // 1. Equal-offered-load keep-alive JSON
    {
        var srv = driver.spawnBuild(target, 5000, max_conn, 5000, 5000, 10000) catch |err| {
            emitSpawnFailure(driver, target, "offered_json", "measure", pair_id, err);
            return;
        };
        defer srv.stop(driver.io);

        const spec = WorkloadSpec{
            .name = "offered_json",
            .req_headers = req_healthz_ka,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = true,
        };
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, clients, 0, null, 15, 0));
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, clients, 0, dur, null, driver.cfg.offered_rate));
    }

    // 2. Equal-offered-load new-connection-per-GET churn on a fresh server/port
    {
        var srv = driver.spawnBuild(target, 5000, max_conn, 5000, 5000, 10000) catch |err| {
            emitSpawnFailure(driver, target, "offered_churn", "measure", pair_id, err);
            return;
        };
        defer srv.stop(driver.io);

        const churn_rate: u64 = @max(@as(u64, 1), @min(driver.cfg.offered_rate, 10_000));
        const churn_spec = WorkloadSpec{
            .name = "offered_churn",
            .req_headers = req_healthz_close,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = false,
        };
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, churn_spec, "warmup", pair_id, clients, 0, null, 15, 0));
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, churn_spec, "measure", pair_id, clients, 0, dur, null, churn_rate));
    }
}

fn runEdgeSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const io = driver.io;
    const gpa = driver.gpa;

    // 1. Cold start on a fresh server
    {
        var srv = driver.spawnBuild(target, 2000, driver.cfg.max_conn, 5000, 5000, 10000) catch |err| {
            emitSpawnFailure(driver, target, "edge_cold_start", "measure", pair_id, err);
            return;
        };
        defer srv.stop(io);

        const cold_spec = WorkloadSpec{
            .name = "edge_cold_start",
            .req_headers = req_healthz_close,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = false,
        };
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, cold_spec, "measure", pair_id, 1, 0, null, 16, 0));
    }

    // 2..6 share a fresh server for sustained reuse, forced close, slow upload, slow reader, recovery.
    var srv = driver.spawnBuild(target, 3000, driver.cfg.max_conn, 5000, 5000, 10000) catch |err| {
        emitSpawnFailure(driver, target, "edge_sustained_reuse", "measure", pair_id, err);
        return;
    };
    defer srv.stop(io);

    // 2. Sustained reuse (200 requests on 1 keep-alive connection)
    {
        const reuse_spec = WorkloadSpec{
            .name = "edge_sustained_reuse",
            .req_headers = req_healthz_ka,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = true,
        };
        var rec = runWorkloadPhase(driver, target, &srv, reuse_spec, "measure", pair_id, 1, 0, null, 200, 0);
        rec.reuse_verified = (rec.reused_requests == 199 and rec.errors_by_stage.reuse == 0);
        rec.ok = rec.ok and rec.reuse_verified;
        driver.emitPhase(target, rec);
    }

    // 3. Forced Connection: close (verify server sends EOF cleanly after response)
    {
        const t0 = Io.Timestamp.now(io, .awake);
        const before_srv = common.readProcStat(io, gpa, srv.pid);
        const before_cli = common.readSelfCpuUs();
        var rbuf: [4096]u8 = undefined;
        var errs: common.ErrorsByStage = .{};
        var lat: common.LatencyRecorder = .{};
        defer lat.deinit(gpa);
        var ok_n: u64 = 0;
        var bytes: u64 = 0;
        for (0..16) |_| {
            var c = common.HttpConn.connect(io, srv.port, &rbuf) catch {
                errs.connect += 1;
                continue;
            };
            defer c.close();
            const r = c.sendAndReceive(req_healthz_close, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 5000, null, 0);
            if (!r.ok) {
                errs.read_head += 1;
                continue;
            }
            if (!c.verifyForcedCloseEof(1000)) {
                errs.reuse += 1;
                continue;
            }
            ok_n += 1;
            bytes += r.bytes;
            lat.record(gpa, r.total_us);
        }
        const elapsed_ms = @as(f64, @floatFromInt(@max(@as(i96, 1), t0.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds()))) / 1_000_000.0;
        const after_srv = common.readProcStat(io, gpa, srv.pid);
        const srv_cpu = after_srv.cpu_us -| before_srv.cpu_us;
        driver.emitPhase(target, .{
            .revision = driver.revision,
            .build = target.name,
            .mode = target.mode,
            .scheduler = target.scheduler,
            .workload = "edge_forced_close",
            .phase = "measure",
            .seed = driver.cfg.seed,
            .paired_run_id = pair_id,
            .clients = 1,
            .idle_peers = 0,
            .elapsed_ms = elapsed_ms,
            .successes = ok_n,
            .errors_by_stage = errs,
            .bytes = bytes,
            .rps = @as(f64, @floatFromInt(ok_n)) / (elapsed_ms / 1000.0),
            .latency_us = lat.summarize(),
            .server_cpu_us = srv_cpu,
            .cpu_us_per_req = if (ok_n > 0) @as(f64, @floatFromInt(srv_cpu)) / @as(f64, @floatFromInt(ok_n)) else 0,
            .client_cpu_us = common.readSelfCpuUs() -| before_cli,
            .rss_kib = after_srv.rss_kib,
            .peak_rss_kib = after_srv.peak_rss_kib,
            .threads = after_srv.threads,
            .fds = after_srv.fds,
            .initial_fds = srv.initial_stat.fds,
            .reuse_verified = true,
            .time_wait = common.countTimeWait(io, gpa),
            .ok = errs.total() == 0 and ok_n == 16,
        });
    }

    // 4. Slow upload (trickle 64 KiB multipart body in 8 KiB chunks with 15ms gaps)
    {
        const t0 = Io.Timestamp.now(io, .awake);
        const before_srv = common.readProcStat(io, gpa, srv.pid);
        const before_cli = common.readSelfCpuUs();
        var rbuf: [4096]u8 = undefined;
        var errs: common.ErrorsByStage = .{};
        var lat: common.LatencyRecorder = .{};
        defer lat.deinit(gpa);
        var ok_n: u64 = 0;
        var bytes: u64 = 0;
        const trials: usize = if (driver.cfg.quick) 2 else 4;
        for (0..trials) |_| {
            var c = common.HttpConn.connect(io, srv.port, &rbuf) catch {
                errs.connect += 1;
                continue;
            };
            defer c.close();
            const r = c.sendSlowUpload(multipart_req_head, multipart_body, 8192, 15, .{ .exact = "ok" }, 5000);
            if (r.ok) {
                ok_n += 1;
                bytes += r.bytes;
                lat.record(gpa, r.total_us);
            } else {
                errs.write += 1;
            }
        }
        const elapsed_ms = @as(f64, @floatFromInt(@max(@as(i96, 1), t0.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds()))) / 1_000_000.0;
        const after_srv = common.readProcStat(io, gpa, srv.pid);
        const srv_cpu = after_srv.cpu_us -| before_srv.cpu_us;
        driver.emitPhase(target, .{
            .revision = driver.revision,
            .build = target.name,
            .mode = target.mode,
            .scheduler = target.scheduler,
            .workload = "edge_slow_upload",
            .phase = "measure",
            .seed = driver.cfg.seed,
            .paired_run_id = pair_id,
            .clients = 1,
            .idle_peers = 0,
            .elapsed_ms = elapsed_ms,
            .successes = ok_n,
            .errors_by_stage = errs,
            .bytes = bytes,
            .rps = @as(f64, @floatFromInt(ok_n)) / (elapsed_ms / 1000.0),
            .latency_us = lat.summarize(),
            .server_cpu_us = srv_cpu,
            .cpu_us_per_req = if (ok_n > 0) @as(f64, @floatFromInt(srv_cpu)) / @as(f64, @floatFromInt(ok_n)) else 0,
            .client_cpu_us = common.readSelfCpuUs() -| before_cli,
            .rss_kib = after_srv.rss_kib,
            .peak_rss_kib = after_srv.peak_rss_kib,
            .threads = after_srv.threads,
            .fds = after_srv.fds,
            .initial_fds = srv.initial_stat.fds,
            .reuse_verified = true,
            .time_wait = common.countTimeWait(io, gpa),
            .ok = errs.total() == 0 and ok_n == trials,
        });
    }

    // 5. Slow reader (download 1 MiB reading slowly)
    {
        const slow_spec = WorkloadSpec{
            .name = "edge_slow_reader",
            .req_headers = req_download_1m_ka,
            .expected = .{ .repeat_byte = .{ .byte = 'x', .len = 1024 * 1024 } },
            .keep_alive = false,
            .timeout_ms = 10000,
            .slow_read_delay_ms = 2,
        };
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, slow_spec, "measure", pair_id, 2, 0, null, 2, 0));
    }

    // 6. Recovery after slow peers close
    {
        io.sleep(.fromMilliseconds(200), .awake) catch {};
        const rec_spec = WorkloadSpec{
            .name = "edge_recovery",
            .req_headers = req_healthz_close,
            .expected = .{ .exact = "{\"status\":\"ok\"}" },
            .keep_alive = false,
        };
        var rec = runWorkloadPhase(driver, target, &srv, rec_spec, "measure", pair_id, 4, 0, null, 16, 0);
        io.sleep(.fromMilliseconds(200), .awake) catch {};
        const post = common.readProcStat(io, gpa, srv.pid);
        rec.fds = post.fds;
        rec.ok = rec.ok and post.fds <= srv.initial_stat.fds + 2;
        driver.emitPhase(target, rec);
    }
}

fn verifyPostTransferRecovery(io: Io, gpa: Allocator, srv: *common.ManagedServer) bool {
    io.sleep(.fromMilliseconds(100), .awake) catch {};
    const post = common.readProcStat(io, gpa, srv.pid);
    if (!post.alive or post.fds > srv.initial_stat.fds + 2) return false;
    var rbuf: [2048]u8 = undefined;
    var c = common.HttpConn.connect(io, srv.port, &rbuf) catch return false;
    defer c.close();
    const res = c.sendAndReceive(req_healthz_close, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 5000, null, 0);
    return res.ok;
}

fn runStreamingSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const clients: usize = 4;
    const stream_cases = [_]struct {
        name: []const u8,
        cand_req: []const u8,
        base_req: []const u8,
        len: usize,
        quick_n: usize,
        default_n: usize,
    }{
        .{
            .name = "stream_mem_64k",
            .cand_req = "GET /stream-mem-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 64 * 1024,
            .quick_n = 20,
            .default_n = 100,
        },
        .{
            .name = "stream_mem_1m",
            .cand_req = "GET /stream-mem-1m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-1m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 1024 * 1024,
            .quick_n = 8,
            .default_n = 30,
        },
        .{
            .name = "stream_mem_16m",
            .cand_req = "GET /stream-mem-16m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-16m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 16 * 1024 * 1024,
            .quick_n = 2,
            .default_n = 6,
        },
        .{
            .name = "stream_file_64k",
            .cand_req = "GET /stream-file-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-file-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 64 * 1024,
            .quick_n = 15,
            .default_n = 60,
        },
        .{
            .name = "stream_file_1m",
            .cand_req = "GET /stream-file-1m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-file-1m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 1024 * 1024,
            .quick_n = 6,
            .default_n = 20,
        },
        .{
            .name = "stream_file_16m",
            .cand_req = "GET /stream-file-16m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-file-16m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 16 * 1024 * 1024,
            .quick_n = 2,
            .default_n = 4,
        },
        .{
            .name = "stream_slow_64k",
            .cand_req = "GET /stream-slow-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-slow-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 64 * 1024,
            .quick_n = 2,
            .default_n = 4,
        },
        .{
            .name = "stream_slow_1m",
            .cand_req = "GET /stream-slow-1m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .base_req = "GET /download-slow-1m HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
            .len = 1024 * 1024,
            .quick_n = 2,
            .default_n = 3,
        },
    };

    for (stream_cases) |sc| {
        // Fresh server per streaming workload so RSS/peak_rss isolates each payload size and backing source.
        var srv = driver.spawnBuild(target, 5000, driver.cfg.max_conn, 5000, 5000, 30000) catch |err| {
            emitSpawnFailure(driver, target, sc.name, "measure", pair_id, err);
            continue;
        };
        defer srv.stop(driver.io);

        const spec = WorkloadSpec{
            .name = sc.name,
            .req_headers = if (target.streaming) sc.cand_req else sc.base_req,
            .expected = .{ .repeat_byte = .{ .byte = 'x', .len = sc.len } },
            .keep_alive = true,
            .timeout_ms = 30000,
        };
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, 1, 0, null, 1, 0));
        const n = if (driver.cfg.quick) sc.quick_n else sc.default_n;
        // Timed transfers make CPU deltas measurable even for short responses.
        // Keep the slow-producer cases at a fixed count to bound their runtime.
        const timed = driver.cfg.stream_duration_ms != 0 and !std.mem.startsWith(u8, sc.name, "stream_slow_");
        var meas = runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, clients, 0, if (timed) driver.cfg.stream_duration_ms else null, if (timed) null else n, 0);
        if (meas.ok and !verifyPostTransferRecovery(driver.io, driver.gpa, &srv)) {
            meas.ok = false;
            meas.errors_by_stage.reuse += 1;
            common.logStderr(driver.io, "[warn] build={s} workload={s} post-transfer recovery failed\n", .{ target.name, sc.name });
        }
        driver.emitPhase(target, meas);
    }

    // Streaming multipart upload (64 KiB paired against httpz /upload; 1 MiB & 16 MiB on candidate /stream-upload).
    {
        var srv = driver.spawnBuild(target, 5000, driver.cfg.max_conn, 5000, 30000, 30000) catch |err| {
            emitSpawnFailure(driver, target, "stream_upload_64k", "measure", pair_id, err);
            return;
        };
        defer srv.stop(driver.io);

        const stream_mp_head_64k = std.fmt.comptimePrint(
            "POST /stream-upload HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\nContent-Type: multipart/form-data; boundary=bench\r\nContent-Length: {d}\r\n\r\n",
            .{multipart_body.len},
        );
        const spec64 = WorkloadSpec{
            .name = "stream_upload_64k",
            .req_headers = if (target.streaming) stream_mp_head_64k else multipart_req_head,
            .req_body = multipart_body,
            .expected = .{ .exact = "ok" },
            .keep_alive = true,
            .timeout_ms = 30000,
        };
        driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec64, "warmup", pair_id, 1, 0, null, 1, 0));
        const n64: usize = if (driver.cfg.quick) 15 else 60;
        var meas64 = runWorkloadPhase(driver, target, &srv, spec64, "measure", pair_id, clients, 0, null, n64, 0);
        // Count uploaded payload bytes for throughput/CPU-per-GiB reporting.
        meas64.bytes = meas64.successes * @as(u64, multipart_body.len);
        const gib64 = @as(f64, @floatFromInt(meas64.bytes)) / (1024.0 * 1024.0 * 1024.0);
        meas64.cpu_us_per_gib = if (gib64 > 0) @as(f64, @floatFromInt(meas64.server_cpu_us)) / gib64 else 0;
        if (meas64.ok and !verifyPostTransferRecovery(driver.io, driver.gpa, &srv)) {
            meas64.ok = false;
            meas64.errors_by_stage.reuse += 1;
        }
        driver.emitPhase(target, meas64);
    }

    if (target.streaming) {
        const upload_sizes = [_]struct { name: []const u8, size: usize, expected: []const u8, quick_n: usize, default_n: usize }{
            .{ .name = "stream_upload_1m", .size = 1024 * 1024, .expected = "ok:1048576", .quick_n = 4, .default_n = 12 },
            .{ .name = "stream_upload_16m", .size = 16 * 1024 * 1024, .expected = "ok:16777216", .quick_n = 2, .default_n = 3 },
        };
        const mp_tail = "\r\n--bench--\r\n";
        for (upload_sizes) |us| {
            const body = driver.gpa.alloc(u8, multipart_header.len + us.size + mp_tail.len) catch continue;
            defer driver.gpa.free(body);
            @memcpy(body[0..multipart_header.len], multipart_header);
            @memset(body[multipart_header.len .. multipart_header.len + us.size], 'x');
            @memcpy(body[multipart_header.len + us.size ..], mp_tail);

            var hdr_buf: [256]u8 = undefined;
            const req_hdr = std.fmt.bufPrint(
                &hdr_buf,
                "POST /stream-upload HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\nContent-Type: multipart/form-data; boundary=bench\r\nContent-Length: {d}\r\n\r\n",
                .{body.len},
            ) catch continue;

            var srv = driver.spawnBuild(target, 5000, driver.cfg.max_conn, 5000, 30000, 30000) catch |err| {
                emitSpawnFailure(driver, target, us.name, "measure", pair_id, err);
                continue;
            };
            defer srv.stop(driver.io);

            const spec = WorkloadSpec{
                .name = us.name,
                .req_headers = req_hdr,
                .req_body = body,
                .expected = .{ .exact = us.expected },
                .keep_alive = true,
                .timeout_ms = 30000,
            };
            driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, 1, 0, null, 1, 0));
            const n = if (driver.cfg.quick) us.quick_n else us.default_n;
            var meas = runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, clients, 0, null, n, 0);
            meas.bytes = meas.successes * @as(u64, body.len);
            const gib = @as(f64, @floatFromInt(meas.bytes)) / (1024.0 * 1024.0 * 1024.0);
            meas.cpu_us_per_gib = if (gib > 0) @as(f64, @floatFromInt(meas.server_cpu_us)) / gib else 0;
            if (meas.ok and !verifyPostTransferRecovery(driver.io, driver.gpa, &srv)) {
                meas.ok = false;
                meas.errors_by_stage.reuse += 1;
            }
            driver.emitPhase(target, meas);
        }
    }
}

// ============================================================================
// Paired Summary Computation & Markdown Tables
// ============================================================================

const WorkloadKey = struct {
    workload: []const u8,
    phase: []const u8,
};

fn collectPairedMetric(
    driver: *Driver,
    base_name: []const u8,
    cand_name: []const u8,
    workload: []const u8,
    phase: []const u8,
    comptime field: []const u8,
    target_ratio: f64,
    seed_salt: u64,
    out_base_fails: *usize,
    out_cand_fails: *usize,
    out_pairs_total: *usize,
) common.RatioStats {
    const gpa = driver.gpa;
    var pair_base: std.ArrayList(f64) = .empty;
    defer pair_base.deinit(gpa);
    var pair_cand: std.ArrayList(f64) = .empty;
    defer pair_cand.deinit(gpa);
    var all_base: std.ArrayList(f64) = .empty;
    defer all_base.deinit(gpa);
    var all_cand: std.ArrayList(f64) = .empty;
    defer all_cand.deinit(gpa);

    var base_fails: usize = 0;
    var cand_fails: usize = 0;
    var max_pair: usize = 0;
    var seen_any = false;
    for (driver.samples.items) |s| {
        if (std.mem.eql(u8, s.workload, workload) and std.mem.eql(u8, s.phase, phase)) {
            seen_any = true;
            if (s.paired_run_id + 1 > max_pair) max_pair = s.paired_run_id + 1;
        }
    }
    if (!seen_any) return .{ .target = target_ratio, .inconclusive = true };

    for (0..max_pair) |p| {
        var b_opt: ?StoredSample = null;
        var c_opt: ?StoredSample = null;
        for (driver.samples.items) |s| {
            if (s.paired_run_id != p) continue;
            if (!std.mem.eql(u8, s.workload, workload) or !std.mem.eql(u8, s.phase, phase)) continue;
            if (std.mem.eql(u8, s.build, base_name)) b_opt = s;
            if (std.mem.eql(u8, s.build, cand_name)) c_opt = s;
        }
        if (b_opt) |b| {
            all_base.append(gpa, @field(b, field)) catch {};
            if (!b.ok) base_fails += 1;
        }
        if (c_opt) |c| {
            all_cand.append(gpa, @field(c, field)) catch {};
            if (!c.ok) cand_fails += 1;
        }
        if (b_opt != null and c_opt != null and b_opt.?.ok and c_opt.?.ok) {
            pair_base.append(gpa, @field(b_opt.?, field)) catch {};
            pair_cand.append(gpa, @field(c_opt.?, field)) catch {};
        }
    }
    out_base_fails.* = base_fails;
    out_cand_fails.* = cand_fails;
    out_pairs_total.* = max_pair;
    var stats = common.computePairedRatioStats(gpa, pair_base.items, pair_cand.items, target_ratio, driver.cfg.seed ^ seed_salt);
    // Always retain absolute baseline and candidate summaries even when a build fails
    // (plan: "If httpz fails a comparison, report the absolute results and its failures.
    // Qualify any relative claim only for workloads with valid paired runs.").
    if (stats.pairs == 0) {
        if (all_base.items.len > 0) {
            const mm = common.minMaxF64(all_base.items);
            stats.baseline_median = common.medianF64(gpa, all_base.items);
            stats.baseline_min = mm.min;
            stats.baseline_max = mm.max;
        }
        if (all_cand.items.len > 0) {
            const mm = common.minMaxF64(all_cand.items);
            stats.candidate_median = common.medianF64(gpa, all_cand.items);
            stats.candidate_min = mm.min;
            stats.candidate_max = mm.max;
        }
    }
    return stats;
}

fn throughputTarget(base_name: []const u8, workload: []const u8) f64 {
    const compare_httpz = std.mem.eql(u8, base_name, "httpz");
    const must_beat = std.mem.eql(u8, workload, "json") or std.mem.eql(u8, workload, "multipart");
    return if (compare_httpz and must_beat) 1.0 else 0.95;
}

fn emitSummariesAndTables(driver: *Driver, suites: SuiteFlags, base_name: []const u8) void {
    const io = driver.io;
    const gpa = driver.gpa;

    // Collect distinct (workload, phase) pairs in encounter order.
    var keys: std.ArrayList(WorkloadKey) = .empty;
    defer keys.deinit(gpa);
    for (driver.samples.items) |s| {
        var found = false;
        for (keys.items) |k| {
            if (std.mem.eql(u8, k.workload, s.workload) and std.mem.eql(u8, k.phase, s.phase)) {
                found = true;
                break;
            }
        }
        if (!found) keys.append(gpa, .{ .workload = s.workload, .phase = s.phase }) catch {};
    }

    // Emit NDJSON summary record for every (workload, phase).
    for (keys.items, 0..) |k, idx| {
        var b_fails: usize = 0;
        var c_fails: usize = 0;
        var pairs_total: usize = 0;
        const rps_target = throughputTarget(base_name, k.workload);
        const rps_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "rps", rps_target, @as(u64, idx) * 17 + 1, &b_fails, &c_fails, &pairs_total);
        const cpu_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "cpu_us_per_req", 1.0, @as(u64, idx) * 17 + 2, &b_fails, &c_fails, &pairs_total);
        const p99_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "p99_us", 1.05, @as(u64, idx) * 17 + 3, &b_fails, &c_fails, &pairs_total);
        const rss_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "rss_kib", 1.0, @as(u64, idx) * 17 + 4, &b_fails, &c_fails, &pairs_total);
        const thr_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "threads", 1.0, @as(u64, idx) * 17 + 5, &b_fails, &c_fails, &pairs_total);
        const ttfb_s = if (std.mem.startsWith(u8, k.workload, "stream_"))
            collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "ttfb_p99_us", 1.05, @as(u64, idx) * 17 + 6, &b_fails, &c_fails, &pairs_total)
        else
            null;

        const any_inc = rps_s.pairs < driver.cfg.pairs or rps_s.inconclusive or cpu_s.inconclusive or p99_s.inconclusive;
        const notes: []const u8 = if (c_fails > 0)
            "candidate_failures"
        else if (b_fails > 0)
            "baseline_failures_retained"
        else if (rps_s.pairs < 2)
            "single_pair_ci_inconclusive"
        else if (any_inc)
            "ci_straddles_target"
        else
            "ok";

        driver.out.emit(gpa, SummaryRecord{
            .revision = driver.revision,
            .workload = k.workload,
            .phase = k.phase,
            .baseline_build = base_name,
            .candidate_build = "candidate",
            .candidate_mode = driver.cfg.candidate_mode,
            .candidate_scheduler = driver.cfg.candidate_scheduler,
            .seed = driver.cfg.seed,
            .pairs_total = pairs_total,
            .valid_pairs = rps_s.pairs,
            .baseline_failures = b_fails,
            .candidate_failures = c_fails,
            .rps = rps_s,
            .cpu_us_per_req = cpu_s,
            .p99_us = p99_s,
            .ttfb_p99_us = ttfb_s,
            .rss_kib = rss_s,
            .threads = thr_s,
            .inconclusive = any_inc,
            .notes = notes,
        });
    }

    // Print Table 1 (Core 8-client workloads) to stderr.
    if (suites.core) {
        common.logStderr(io, "\n### Table 1: Core 8-client workloads ({s} -> candidate[{s}/{s}], pairs={d}, seed=0x{x})\n\n", .{
            base_name, driver.cfg.candidate_mode, driver.cfg.candidate_scheduler, driver.cfg.pairs, driver.cfg.seed,
        });
        common.logStderr(io, "| Workload | Requests/s ({s} -> cand, ratio [95% CI]) | CPU us/req ({s} -> cand, ratio [95% CI]) | p99 us ({s} -> cand, ratio [95% CI]) | Status |\n", .{ base_name, base_name, base_name });
        common.logStderr(io, "| --- | ---: | ---: | ---: | --- |\n", .{});

        const core_rows = [_]struct { key: []const u8, label: []const u8 }{
            .{ .key = "json", .label = "Small JSON" },
            .{ .key = "multipart", .label = "64 KiB multipart" },
            .{ .key = "download", .label = "1 MiB fixed buffer" },
            .{ .key = "churn", .label = "New connection per GET" },
        };
        for (core_rows, 0..) |row, i| {
            var bf: usize = 0;
            var cf: usize = 0;
            var pt: usize = 0;
            const rps_s = collectPairedMetric(driver, base_name, "candidate", row.key, "measure", "rps", throughputTarget(base_name, row.key), 100 + i, &bf, &cf, &pt);
            const cpu_s = collectPairedMetric(driver, base_name, "candidate", row.key, "measure", "cpu_us_per_req", 1.0, 200 + i, &bf, &cf, &pt);
            const p99_s = collectPairedMetric(driver, base_name, "candidate", row.key, "measure", "p99_us", 1.05, 300 + i, &bf, &cf, &pt);
            const status: []const u8 = if (cf > 0) "CAND_FAIL" else if (bf > 0) "BASE_FAIL" else if (rps_s.pairs < driver.cfg.pairs or rps_s.inconclusive or cpu_s.inconclusive or p99_s.inconclusive) "inconclusive" else "ok";
            var rps_buf: [64]u8 = undefined;
            var cpu_buf: [64]u8 = undefined;
            var p99_buf: [64]u8 = undefined;
            const rps_ratio_str = if (rps_s.pairs > 0)
                std.fmt.bufPrint(&rps_buf, "{d:.2}x [{d:.2}..{d:.2}]", .{ rps_s.ratio_median, rps_s.ci95_low, rps_s.ci95_high }) catch "N/A"
            else
                "N/A";
            const cpu_ratio_str = if (cpu_s.pairs > 0)
                std.fmt.bufPrint(&cpu_buf, "{d:.2}x [{d:.2}..{d:.2}]", .{ cpu_s.ratio_median, cpu_s.ci95_low, cpu_s.ci95_high }) catch "N/A"
            else
                "N/A";
            const p99_ratio_str = if (p99_s.pairs > 0)
                std.fmt.bufPrint(&p99_buf, "{d:.2}x [{d:.2}..{d:.2}]", .{ p99_s.ratio_median, p99_s.ci95_low, p99_s.ci95_high }) catch "N/A"
            else
                "N/A";
            common.logStderr(
                io,
                "| {s} | {d:.0} -> {d:.0} ({s}) | {d:.1} -> {d:.1} ({s}) | {d:.0} -> {d:.0} ({s}) | {s} |\n",
                .{
                    row.label,
                    rps_s.baseline_median,
                    rps_s.candidate_median,
                    rps_ratio_str,
                    cpu_s.baseline_median,
                    cpu_s.candidate_median,
                    cpu_ratio_str,
                    p99_s.baseline_median,
                    p99_s.candidate_median,
                    p99_ratio_str,
                    status,
                },
            );
        }
    }

    // Print Table 2 (Idle keep-alive staged probe) to stderr.
    if (suites.idle) {
        common.logStderr(io, "\n### Table 2: Idle keep-alive staged probe (idle_ms={d}, wait_ms={d})\n\n", .{
            driver.cfg.idle_ms, driver.cfg.idle_wait_ms,
        });
        common.logStderr(io, "| Open peers | {s} threads | cand threads | {s} RSS KiB | cand RSS KiB | {s} FDs | cand FDs | Status |\n", .{ base_name, base_name, base_name });
        common.logStderr(io, "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n", .{});

        for (keys.items) |k| {
            if (!std.mem.eql(u8, k.workload, "idle_probe")) continue;
            const label: []const u8 = if (std.mem.eql(u8, k.phase, "fresh"))
                "Fresh"
            else if (std.mem.eql(u8, k.phase, "drained"))
                "2 s after disconnect"
            else if (std.mem.startsWith(u8, k.phase, "idle_"))
                k.phase["idle_".len..]
            else
                k.phase;

            var b_thr: std.ArrayList(f64) = .empty;
            defer b_thr.deinit(gpa);
            var c_thr: std.ArrayList(f64) = .empty;
            defer c_thr.deinit(gpa);
            var b_rss: std.ArrayList(f64) = .empty;
            defer b_rss.deinit(gpa);
            var c_rss: std.ArrayList(f64) = .empty;
            defer c_rss.deinit(gpa);
            var b_fd: usize = 0;
            var c_fd: usize = 0;
            var b_err: u64 = 0;
            var c_err: u64 = 0;
            for (driver.samples.items) |s| {
                if (!std.mem.eql(u8, s.workload, "idle_probe") or !std.mem.eql(u8, s.phase, k.phase)) continue;
                if (std.mem.eql(u8, s.build, base_name)) {
                    b_thr.append(gpa, s.threads) catch {};
                    b_rss.append(gpa, s.rss_kib) catch {};
                    b_fd = s.fds;
                    b_err += s.errors;
                } else if (std.mem.eql(u8, s.build, "candidate")) {
                    c_thr.append(gpa, s.threads) catch {};
                    c_rss.append(gpa, s.rss_kib) catch {};
                    c_fd = s.fds;
                    c_err += s.errors;
                }
            }
            const status: []const u8 = if (c_err > 0) "CAND_ERR" else if (b_err > 0) "BASE_ERR" else "ok";
            common.logStderr(io, "| {s} | {d:.0} | {d:.0} | {d:.0} | {d:.0} | {d} | {d} | {s} |\n", .{
                label,
                common.medianF64(gpa, b_thr.items),
                common.medianF64(gpa, c_thr.items),
                common.medianF64(gpa, b_rss.items),
                common.medianF64(gpa, c_rss.items),
                b_fd,
                c_fd,
                status,
            });
        }
    }

    // Dedicated Streaming table with TTFB, completion p99, MiB/s, CPU/GiB, RSS and Peak RSS.
    if (suites.streaming) {
        common.logStderr(io, "\n### Streaming suite ({s} -> candidate[{s}/{s}], window={d})\n\n", .{
            base_name, driver.cfg.candidate_mode, driver.cfg.candidate_scheduler, driver.cfg.candidate_stream_window,
        });
        common.logStderr(io, "| Workload | TTFB p50/p99 us ({s} -> cand) | Comp p99 us ({s} -> cand) | MiB/s ({s} -> cand) | CPU us/GiB ({s} -> cand) | RSS/Peak KiB ({s} -> cand) | Status |\n", .{
            base_name, base_name, base_name, base_name, base_name,
        });
        common.logStderr(io, "| --- | ---: | ---: | ---: | ---: | ---: | --- |\n", .{});
        for (keys.items) |k| {
            if (!std.mem.startsWith(u8, k.workload, "stream_")) continue;
            var b_ttfb50: std.ArrayList(f64) = .empty;
            defer b_ttfb50.deinit(gpa);
            var b_ttfb99: std.ArrayList(f64) = .empty;
            defer b_ttfb99.deinit(gpa);
            var c_ttfb50: std.ArrayList(f64) = .empty;
            defer c_ttfb50.deinit(gpa);
            var c_ttfb99: std.ArrayList(f64) = .empty;
            defer c_ttfb99.deinit(gpa);
            var b_p99: std.ArrayList(f64) = .empty;
            defer b_p99.deinit(gpa);
            var c_p99: std.ArrayList(f64) = .empty;
            defer c_p99.deinit(gpa);
            var b_mibs: std.ArrayList(f64) = .empty;
            defer b_mibs.deinit(gpa);
            var c_mibs: std.ArrayList(f64) = .empty;
            defer c_mibs.deinit(gpa);
            var b_cpu: std.ArrayList(f64) = .empty;
            defer b_cpu.deinit(gpa);
            var c_cpu: std.ArrayList(f64) = .empty;
            defer c_cpu.deinit(gpa);
            var b_rss: std.ArrayList(f64) = .empty;
            defer b_rss.deinit(gpa);
            var b_peak: std.ArrayList(f64) = .empty;
            defer b_peak.deinit(gpa);
            var c_rss: std.ArrayList(f64) = .empty;
            defer c_rss.deinit(gpa);
            var c_peak: std.ArrayList(f64) = .empty;
            defer c_peak.deinit(gpa);
            var b_fail: usize = 0;
            var c_fail: usize = 0;

            for (driver.samples.items) |s| {
                if (!std.mem.eql(u8, s.workload, k.workload) or !std.mem.eql(u8, s.phase, k.phase)) continue;
                const mibs = if (s.elapsed_ms > 0)
                    (@as(f64, @floatFromInt(s.bytes)) / (1024.0 * 1024.0)) / (s.elapsed_ms / 1000.0)
                else
                    0;
                if (std.mem.eql(u8, s.build, base_name)) {
                    b_ttfb50.append(gpa, @floatFromInt(s.ttfb_p50_us)) catch {};
                    b_ttfb99.append(gpa, s.ttfb_p99_us) catch {};
                    b_p99.append(gpa, s.p99_us) catch {};
                    b_mibs.append(gpa, mibs) catch {};
                    b_cpu.append(gpa, s.cpu_us_per_gib) catch {};
                    b_rss.append(gpa, s.rss_kib) catch {};
                    b_peak.append(gpa, s.peak_rss_kib) catch {};
                    if (!s.ok) b_fail += 1;
                } else if (std.mem.eql(u8, s.build, "candidate")) {
                    c_ttfb50.append(gpa, @floatFromInt(s.ttfb_p50_us)) catch {};
                    c_ttfb99.append(gpa, s.ttfb_p99_us) catch {};
                    c_p99.append(gpa, s.p99_us) catch {};
                    c_mibs.append(gpa, mibs) catch {};
                    c_cpu.append(gpa, s.cpu_us_per_gib) catch {};
                    c_rss.append(gpa, s.rss_kib) catch {};
                    c_peak.append(gpa, s.peak_rss_kib) catch {};
                    if (!s.ok) c_fail += 1;
                }
            }
            const status: []const u8 = if (c_fail > 0) "CAND_FAIL" else if (b_fail > 0) "BASE_FAIL" else "ok";
            common.logStderr(
                io,
                "| {s} | {d:.0}/{d:.0} -> {d:.0}/{d:.0} | {d:.0} -> {d:.0} | {d:.1} -> {d:.1} | {d:.0} -> {d:.0} | {d:.0}/{d:.0} -> {d:.0}/{d:.0} | {s} |\n",
                .{
                    k.workload,
                    common.medianF64(gpa, b_ttfb50.items),
                    common.medianF64(gpa, b_ttfb99.items),
                    common.medianF64(gpa, c_ttfb50.items),
                    common.medianF64(gpa, c_ttfb99.items),
                    common.medianF64(gpa, b_p99.items),
                    common.medianF64(gpa, c_p99.items),
                    common.medianF64(gpa, b_mibs.items),
                    common.medianF64(gpa, c_mibs.items),
                    common.medianF64(gpa, b_cpu.items),
                    common.medianF64(gpa, c_cpu.items),
                    common.medianF64(gpa, b_rss.items),
                    common.medianF64(gpa, b_peak.items),
                    common.medianF64(gpa, c_rss.items),
                    common.medianF64(gpa, c_peak.items),
                    status,
                },
            );
        }
    }

    // Compact summary of any additional suites run (mixed, sweep, offered, edge).
    if (suites.mixed or suites.sweep or suites.offered or suites.edge) {
        common.logStderr(io, "\n### Additional suites summary\n\n", .{});
        common.logStderr(io, "| Workload | Phase | {s} RPS -> cand | {s} CPU us/req -> cand | {s} p99 us -> cand | cand RSS KiB | Status |\n", .{ base_name, base_name, base_name });
        common.logStderr(io, "| --- | --- | ---: | ---: | ---: | ---: | --- |\n", .{});
        for (keys.items, 0..) |k, i| {
            if (std.mem.eql(u8, k.workload, "json") or
                std.mem.eql(u8, k.workload, "multipart") or
                std.mem.eql(u8, k.workload, "download") or
                std.mem.eql(u8, k.workload, "churn") or
                std.mem.eql(u8, k.workload, "idle_probe") or
                std.mem.startsWith(u8, k.workload, "stream_")) continue;
            var bf: usize = 0;
            var cf: usize = 0;
            var pt: usize = 0;
            const rps_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "rps", 0.95, 500 + i, &bf, &cf, &pt);
            const cpu_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "cpu_us_per_req", 1.0, 550 + i, &bf, &cf, &pt);
            const p99_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "p99_us", 1.05, 600 + i, &bf, &cf, &pt);
            const rss_s = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "rss_kib", 1.0, 700 + i, &bf, &cf, &pt);
            const status: []const u8 = if (cf > 0) "CAND_FAIL" else if (bf > 0) "BASE_FAIL" else "ok";
            common.logStderr(io, "| {s} | {s} | {d:.1} -> {d:.1} | {d:.2} -> {d:.2} | {d:.0} -> {d:.0} | {d:.0} | {s} |\n", .{
                k.workload, k.phase, rps_s.baseline_median, rps_s.candidate_median, cpu_s.baseline_median, cpu_s.candidate_median, p99_s.baseline_median, p99_s.candidate_median, rss_s.candidate_median, status,
            });
        }
    }
    common.logStderr(io, "\n", .{});
}

fn nextArg(args: *std.process.Args.Iterator, flag: []const u8) ![]const u8 {
    return args.next() orelse {
        std.debug.print("missing value for {s}\n", .{flag});
        return error.InvalidArgument;
    };
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const gpa = init.gpa;

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.next();

    var cfg = Config{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--httpz-bin")) {
            cfg.httpz_bin = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--candidate-bin")) {
            cfg.candidate_bin = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--baseline-bin")) {
            cfg.baseline_bin = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--candidate-mode")) {
            cfg.candidate_mode = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--candidate-scheduler")) {
            cfg.candidate_scheduler = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--candidate-workers")) {
            cfg.candidate_workers = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--candidate-hot-wait-ms")) {
            cfg.candidate_hot_wait_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
            if (cfg.candidate_hot_wait_ms.? > 2) return error.InvalidArgument;
        } else if (std.mem.eql(u8, arg, "--candidate-stream-window")) {
            cfg.candidate_stream_window = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--baseline-mode")) {
            cfg.baseline_mode = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--baseline-scheduler")) {
            cfg.baseline_scheduler = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--baseline-workers")) {
            cfg.baseline_workers = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--baseline-streaming")) {
            cfg.baseline_streaming = true;
        } else if (std.mem.eql(u8, arg, "--baseline-stream-window")) {
            cfg.baseline_stream_window = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--stream-duration-ms")) {
            cfg.stream_duration_ms = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--revision")) {
            cfg.revision = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--seed")) {
            cfg.seed = try std.fmt.parseInt(u64, try nextArg(&args, arg), 0);
        } else if (std.mem.eql(u8, arg, "--pairs")) {
            cfg.pairs = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
            cfg.pairs_set = true;
        } else if (std.mem.eql(u8, arg, "--duration-ms")) {
            cfg.duration_ms = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
            cfg.duration_set = true;
        } else if (std.mem.eql(u8, arg, "--suite")) {
            cfg.suite_spec = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--rate")) {
            cfg.offered_rate = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--offered-clients")) {
            cfg.offered_clients = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--idle-ms")) {
            cfg.idle_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--idle-wait-ms")) {
            cfg.idle_wait_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--idle-peers")) {
            cfg.idle_max_peers = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--max-conn")) {
            cfg.max_conn = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--metrics")) {
            const v = try nextArg(&args, arg);
            cfg.metrics = std.mem.eql(u8, v, "1") or std.mem.eql(u8, v, "true");
        } else if (std.mem.eql(u8, arg, "--quick")) {
            cfg.quick = true;
        } else if (std.mem.eql(u8, arg, "--full")) {
            cfg.full = true;
        } else if (std.mem.eql(u8, arg, "--sustained-churn")) {
            cfg.sustained_churn = true;
        } else {
            common.logStderr(io, "unknown flag: {s}\n", .{arg});
            return error.InvalidArgument;
        }
    }

    if (cfg.full) {
        if (!cfg.pairs_set) cfg.pairs = 6;
        if (!cfg.duration_set) cfg.duration_ms = 30_000;
    } else if (cfg.quick) {
        if (!cfg.pairs_set) cfg.pairs = 1;
        if (!cfg.duration_set) cfg.duration_ms = 500;
    }

    const suites = if (cfg.suite_spec) |s|
        try SuiteFlags.parse(s)
    else if (cfg.full)
        SuiteFlags.enableFull()
    else
        SuiteFlags.enableAllDefault();

    if (cfg.offered_clients == 0 or cfg.offered_clients > std.math.maxInt(usize) - 32) return error.InvalidArgument;
    _ = try Offered.count(cfg.offered_rate, if (cfg.quick) 500 else cfg.duration_ms);

    const cand_bin = cfg.candidate_bin orelse {
        common.logStderr(io, "error: --candidate-bin is required\n", .{});
        return error.MissingCandidateBin;
    };

    const detected_rev = if (cfg.revision == null) common.detectGitRevision(io, gpa) else null;
    defer if (detected_rev) |r| gpa.free(r);
    const rev = cfg.revision orelse detected_rev.?;

    var targets: std.ArrayList(BuildTarget) = .empty;
    defer targets.deinit(gpa);

    if (cfg.httpz_bin) |hb| {
        try targets.append(gpa, .{
            .name = "httpz",
            .bin = hb,
            .is_httpz = true,
            .mode = "httpz",
            .scheduler = "httpz",
        });
    }
    if (cfg.baseline_bin) |bb| {
        try targets.append(gpa, .{
            .name = "baseline",
            .bin = bb,
            .is_httpz = false,
            .mode = cfg.baseline_mode,
            .scheduler = cfg.baseline_scheduler,
            .workers = cfg.baseline_workers,
            .streaming = cfg.baseline_streaming,
            .stream_window = cfg.baseline_stream_window,
        });
    }
    try targets.append(gpa, .{
        .name = "candidate",
        .bin = cand_bin,
        .is_httpz = false,
        .mode = cfg.candidate_mode,
        .scheduler = cfg.candidate_scheduler,
        .workers = cfg.candidate_workers,
        .hot_wait_ms = cfg.candidate_hot_wait_ms,
        .streaming = true,
        .stream_window = cfg.candidate_stream_window,
    });

    var driver = Driver{
        .io = io,
        .gpa = gpa,
        .cfg = cfg,
        .revision = rev,
        .out = .{ .io = io },
    };
    defer driver.deinit();

    common.logStderr(io, "bench-driver rev={s} zig={s} pairs={d} duration_ms={d} mode={s} scheduler={s} seed=0x{x}\n", .{
        rev, builtin.zig_version_string, cfg.pairs, cfg.duration_ms, cfg.candidate_mode, cfg.candidate_scheduler, cfg.seed,
    });

    for (0..cfg.pairs) |pair_id| {
        const reverse_order = (pair_id % 2 == 1);
        common.logStderr(io, "--- pair {d}/{d} (order={s}) ---\n", .{
            pair_id + 1, cfg.pairs, if (reverse_order) "candidate-first" else "baseline-first",
        });

        for (0..targets.items.len) |step| {
            const idx = if (reverse_order) (targets.items.len - 1 - step) else step;
            const target = targets.items[idx];
            if (suites.core) runCoreSuiteForTarget(&driver, target, pair_id);
            if (suites.idle) runIdleProbeForTarget(&driver, target, pair_id);
            if (suites.sweep) runSweepSuiteForTarget(&driver, target, pair_id);
            if (suites.mixed) runMixedSuiteForTarget(&driver, target, pair_id);
            if (suites.offered) runOfferedSuiteForTarget(&driver, target, pair_id);
            if (suites.edge) runEdgeSuiteForTarget(&driver, target, pair_id);
            if (suites.streaming) runStreamingSuiteForTarget(&driver, target, pair_id);
        }
    }

    // Keep the same candidate samples for both paired comparisons. Each
    // baseline can fail independently and has its own throughput target.
    if (cfg.httpz_bin != null) emitSummariesAndTables(&driver, suites, "httpz");
    if (cfg.baseline_bin != null) emitSummariesAndTables(&driver, suites, "baseline");
    if (cfg.httpz_bin == null and cfg.baseline_bin == null) emitSummariesAndTables(&driver, suites, "candidate");

    if (driver.candidate_unexpected_errors > 0) {
        common.logStderr(io, "[FAIL] candidate recorded {d} unexpected errors (baseline errors retained: {d})\n", .{
            driver.candidate_unexpected_errors, driver.baseline_errors,
        });
        return error.CandidateBenchmarkErrors;
    }
    common.logStderr(io, "[PASS] candidate completed with 0 unexpected errors (baseline errors retained: {d})\n", .{
        driver.baseline_errors,
    });
}
