//! Repeatable paired HTTP benchmark and idle keep-alive driver.
//! Emits pure NDJSON records to stdout (1 JSON object per line) and human diagnostics + Markdown tables to stderr.
const std = @import("std");
const builtin = @import("builtin");
const common = @import("common.zig");
const order = @import("order.zig");
const host = @import("host.zig");
const download = @import("download.zig");
const startup = @import("startup.zig");
const upload = @import("upload.zig");
const app_suite = @import("app.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const multipart_file: [65536]u8 = @splat('x');
const multipart_body = upload.header ++ multipart_file ++ upload.trailer;

const req_healthz_ka = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n";
const req_healthz_close = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
const req_download_1m_ka = "GET /download HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n";

const multipart_req_head = std.fmt.comptimePrint(
    "POST /upload HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\nContent-Type: multipart/form-data; boundary=bench\r\nContent-Length: {d}\r\n\r\n",
    .{multipart_body.len},
);

const SuiteFlags = struct {
    core: bool = false,
    json: bool = false,
    traffic: bool = false,
    app: bool = false,
    idle: bool = false,
    sweep: bool = false,
    workers: bool = false,
    mixed: bool = false,
    offered: bool = false,
    rates: bool = false,
    edge: bool = false,
    startup: bool = false,
    streaming: bool = false,
    uploads: bool = false,
    downloads: bool = false,

    fn enableAllDefault() SuiteFlags {
        return .{ .core = true, .idle = true, .mixed = true };
    }

    fn enableFull() SuiteFlags {
        return .{
            .core = true,
            .traffic = true,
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
                const full = enableFull();
                inline for (@typeInfo(SuiteFlags).@"struct".field_names) |name| {
                    if (@field(full, name)) @field(flags, name) = true;
                }
            } else if (std.mem.eql(u8, tok, "core")) {
                flags.core = true;
            } else if (std.mem.eql(u8, tok, "json")) {
                flags.json = true;
            } else if (std.mem.eql(u8, tok, "traffic")) {
                flags.traffic = true;
            } else if (std.mem.eql(u8, tok, "app")) {
                flags.app = true;
            } else if (std.mem.eql(u8, tok, "idle")) {
                flags.idle = true;
            } else if (std.mem.eql(u8, tok, "sweep")) {
                flags.sweep = true;
            } else if (std.mem.eql(u8, tok, "workers")) {
                flags.workers = true;
            } else if (std.mem.eql(u8, tok, "mixed")) {
                flags.mixed = true;
            } else if (std.mem.eql(u8, tok, "offered")) {
                flags.offered = true;
            } else if (std.mem.eql(u8, tok, "rates")) {
                flags.rates = true;
            } else if (std.mem.eql(u8, tok, "edge")) {
                flags.edge = true;
            } else if (std.mem.eql(u8, tok, "startup")) {
                flags.startup = true;
            } else if (std.mem.eql(u8, tok, "streaming")) {
                flags.streaming = true;
            } else if (std.mem.eql(u8, tok, "downloads")) {
                flags.downloads = true;
            } else if (std.mem.eql(u8, tok, "uploads")) {
                flags.uploads = true;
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
    matched_uploads: bool = false,
    matched_downloads: bool = false,
    client_cpus: ?[]const u8 = null,
    server_cpus: ?[]const u8 = null,
    sweep_max: usize = 128,
    worker_sweep: ?[]const u8 = null,
    idle_samples: ?usize = null,
    startup_samples: ?usize = null,
    upload_duration_ms: ?u64 = null,
    revision: ?[]const u8 = null,
    seed: u64 = 0x2026_1226,
    pairs: usize = 3,
    pairs_set: bool = false,
    duration_ms: u64 = 2000,
    duration_set: bool = false,
    suite_spec: ?[]const u8 = null,
    offered_rate: u64 = 5000,
    rates: ?[]const u8 = null,
    capacity_rps: ?u64 = null,
    offered_clients: usize = 8,
    active_clients: ?usize = null,
    idle_ms: u32 = 1000,
    idle_wait_ms: u32 = 100,
    idle_max_peers: usize = 120,
    max_conn: usize = 128,
    metrics: bool = false,
    quick: bool = false,
    full: bool = false,
    sustained_churn: bool = false,
    randomized: bool = false,
    cooldown_ms: u32 = 0,
    max_time_wait: ?usize = null,
    settle_timeout_ms: u32 = 60_000,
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
    corruption_rejected: ?bool = null,
    startup: bool = false,

    fn connectionLimit(self: BuildTarget, requested: usize) usize {
        return if (self.is_httpz) 8192 else requested;
    }
};

const PhaseRecord = struct {
    order_index: usize = 0,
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
    upload: ?upload.Metadata = null,
    traffic: ?worker_mod.Traffic = null,
    app: ?worker_mod.App = null,
    download: ?download.Metadata = null,
    startup: ?startup.Metadata = null,
    client_cpus: ?[]const u8 = null,
    server_cpus: ?[]const u8 = null,
    time_wait_limit: ?usize = null,
    saturation: host.Saturation = .{},
    offered_rps: u64 = 0,
    scheduled_requests: u64 = 0,
    capacity_rps: ?u64 = null,
    rate_sweep: ?Offered.Plan = null,
    attempts: ?usize = null,
    missed_arrivals: ?u64 = null,
    schedule_delay_us: ?common.LatencySummary = null,
    request_latency_us: ?common.LatencySummary = null,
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
    server_cpu_ticks: ?common.CpuTicks = null,
    cpu_us_per_req: f64,
    client_cpu_us: u64,
    rss_kib: u64,
    peak_rss_kib: u64,
    threads: usize,
    fds: usize,
    initial_fds: usize,
    reuse_verified: bool,
    time_wait: ?usize,
    reused_requests: u64 = 0,
    ttfb_p50_us: u64 = 0,
    ttfb_p99_us: u64 = 0,
    cpu_us_per_gib: f64 = 0,
    idle_gap_min_ms: f64 = 0,
    idle_rounds: ?usize = null,
    idle_wait_ms: ?u32 = null,
    measurement_ms: ?u64 = null,
    metrics_enabled: bool = false,
    connection_limit: ?usize = null,
    idle_timeout_ms: ?u32 = null,
    idle_gap_max_ms: f64 = 0,
    premature_closes: u64 = 0,
    expired_closes: u64 = 0,
    ok: bool = true,
};

const SummaryRecord = struct {
    order_sensitive: bool,
    host_limited: bool,
    matched_downloads: bool,
    order_effect: order.Effect,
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
    matched_uploads: bool,
    cpu_us_per_gib: ?common.RatioStats,
    p99_us: common.RatioStats,
    request_p99_us: ?common.RatioStats,
    ttfb_p99_us: ?common.RatioStats,
    startup: ?struct {
        launch_to_connect_p50_us: common.RatioStats,
        launch_to_connect_p99_us: common.RatioStats,
        launch_to_response_p50_us: common.RatioStats,
        launch_to_response_p99_us: common.RatioStats,
    } = null,
    rss_kib: common.RatioStats,
    threads: common.RatioStats,
    inconclusive: bool,
    notes: []const u8,
};

const StoredSample = struct {
    host_limited: bool,
    order_index: usize,
    build: []const u8,
    workload: []const u8,
    phase: []const u8,
    paired_run_id: usize,
    rps: f64,
    cpu_us_per_req: f64,
    p99_us: f64,
    request_p99_us: u64,
    launch_to_connect_p50_us: f64,
    launch_to_connect_p99_us: f64,
    launch_to_response_p50_us: f64,
    launch_to_response_p99_us: f64,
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
    rate_sweep: ?Offered.Plan = null,
    order_index: usize = 0,
    io: Io,
    gpa: Allocator,
    cfg: Config,
    placement: host.Placement,
    tw_limit: ?usize,
    revision: []const u8,
    out: common.NdjsonStdout,
    samples: std.ArrayList(StoredSample) = .empty,
    owned_strings: std.ArrayList([]u8) = .empty,
    candidate_unexpected_errors: u64 = 0,
    baseline_errors: u64 = 0,
    matched_upload_failed: bool = false,
    app_failed: bool = false,
    rate_failed: bool = false,
    matched_download_failed: bool = false,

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
        if (std.mem.eql(u8, rec.workload, RateSweep.workload)) rec.rate_sweep = self.rate_sweep;
        rec.order_index = self.order_index;
        rec.configured_workers = target.workers;
        rec.metrics_enabled = self.cfg.metrics and !target.is_httpz;
        rec.hot_wait_ms = target.hot_wait_ms;
        rec.stream_window = target.stream_window;
        rec.streaming = target.streaming;
        rec.client_cpus = self.cfg.client_cpus;
        rec.server_cpus = self.cfg.server_cpus;
        rec.time_wait_limit = self.tw_limit;
        rec.saturation = host.Saturation.detect(rec, self.tw_limit, self.placement.client_count, self.placement.server_count);
        if (rec.download) |meta| {
            rec.streaming = meta.source != .fixed;
            if (!rec.ok) self.matched_download_failed = true;
        }
        if (rec.upload) |meta| {
            if (meta.matched) rec.streaming = !target.is_httpz;
            if (!rec.ok and meta.matched) self.matched_upload_failed = true;
        }
        if (!rec.ok and std.mem.eql(u8, rec.workload, "app")) self.app_failed = true;
        self.out.emit(self.gpa, rec);
        if (!std.mem.eql(u8, rec.phase, "warmup")) {
            if (rec.saturation.limited()) common.logStderr(self.io, "[warn] {s} {s}/{s} near capacity, client CPU {any}, TIME_WAIT {any}\n", .{ target.name, rec.workload, rec.phase, rec.saturation.client_cpu, rec.saturation.time_wait });
            self.samples.append(self.gpa, .{
                .host_limited = rec.saturation.limited(),
                .order_index = self.order_index,
                .build = rec.build,
                .workload = rec.workload,
                .phase = rec.phase,
                .paired_run_id = rec.paired_run_id,
                .rps = rec.rps,
                .cpu_us_per_req = rec.cpu_us_per_req,
                .p99_us = @floatFromInt(rec.latency_us.p99),
                .request_p99_us = if (rec.request_latency_us) |r| if (r.count >= Offered.min_p99_samples) r.p99 else 0 else 0,
                .launch_to_connect_p50_us = if (rec.startup) |m| @floatFromInt(m.launch_to_connect_us.p50) else 0,
                .launch_to_connect_p99_us = if (rec.startup) |m| @floatFromInt(m.launch_to_connect_us.p99) else 0,
                .launch_to_response_p50_us = if (rec.startup) |m| @floatFromInt(m.launch_to_response_us.p50) else 0,
                .launch_to_response_p99_us = if (rec.startup) |m| @floatFromInt(m.launch_to_response_us.p99) else 0,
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
            }) catch {
                self.out.failed = true;
            };
        }
        if (!rec.ok) {
            if (rec.rate_sweep != null) self.rate_failed = true;
            if (std.mem.eql(u8, rec.build, "candidate")) {
                self.candidate_unexpected_errors += @max(@as(u64, 1), rec.errors_by_stage.total());
            } else {
                self.baseline_errors += @max(@as(u64, 1), rec.errors_by_stage.total());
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

        const chosen_port: u16 = if (target.is_httpz or target.startup) try common.pickFreePort(self.io) else 0;
        const port_str = std.fmt.bufPrint(&port_buf, "{d}", .{chosen_port}) catch unreachable;
        const idle_str = std.fmt.bufPrint(&idle_buf, "{d}", .{idle_ms}) catch unreachable;

        try argv.append(self.gpa, target.bin);
        try argv.append(self.gpa, "--port");
        try argv.append(self.gpa, port_str);
        try argv.append(self.gpa, "--idle-ms");
        try argv.append(self.gpa, idle_str);
        const limit = target.connectionLimit(max_conn);
        try argv.append(self.gpa, "--max-conn");
        try argv.append(self.gpa, try std.fmt.bufPrint(&mc_buf, "{d}", .{limit}));

        if (target.is_httpz) {
            const req_ms = @max(header_ms, body_ms);
            const req_str = std.fmt.bufPrint(&hdr_buf, "{d}", .{req_ms}) catch unreachable;
            try argv.append(self.gpa, "--threads");
            try argv.append(self.gpa, try std.fmt.bufPrint(&wk_buf, "{d}", .{target.workers}));
            try argv.append(self.gpa, "--request-ms");
            try argv.append(self.gpa, req_str);
        } else {
            const hdr_str = std.fmt.bufPrint(&hdr_buf, "{d}", .{header_ms}) catch unreachable;
            const body_str = std.fmt.bufPrint(&body_buf, "{d}", .{body_ms}) catch unreachable;
            const wr_str = std.fmt.bufPrint(&wr_buf, "{d}", .{write_ms}) catch unreachable;
            try argv.append(self.gpa, "--mode");
            try argv.append(self.gpa, target.mode);
            try argv.append(self.gpa, "--scheduler");
            try argv.append(self.gpa, target.scheduler);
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
        }
        if (target.startup) return common.ManagedServer.spawnReady(self.io, argv.items, chosen_port, &self.placement);
        const expected_port = if (target.is_httpz) chosen_port else null;
        var server = try common.ManagedServer.spawnPlaced(self.io, self.gpa, argv.items, expected_port, target.is_httpz, &self.placement);
        server.connection_limit = limit;
        server.idle_timeout_ms = idle_ms;
        return server;
    }
};

// ============================================================================
// Concurrent Load Runner (steady time-bounded, fixed-count, or offered-rate)
// ============================================================================

const worker_mod = @import("worker.zig");
const WorkloadSpec = worker_mod.WorkloadSpec;
const Offered = worker_mod.Offered;
const WorkerConfig = worker_mod.WorkerConfig;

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
        var timings: Offered.Timings = .{};
        defer timings.deinit(t.allocator);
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
            .offered_timings = if (case.scheduled) &timings else null,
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
        if (case.scheduled) {
            try t.expectEqualSlices(u64, &.{ 4_000, 40_000 }, timings.delay.samples.items);
            try t.expectEqualSlices(u64, &.{ 37_000, 37_000 }, timings.request.samples.items);
        }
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
    var before_cli_cpu: u64 = undefined;
    var start_ts: Io.Timestamp = undefined;
    var start_gate: Io.Event = .unset;
    const scheduled = if (offered_rps_total == 0) 0 else Offered.count(offered_rps_total, duration_ms.?) catch unreachable; // validated at startup
    const measure_rates = scheduled > 0 and std.mem.eql(u8, spec.name, RateSweep.workload);
    const timings = if (measure_rates) gpa.alloc(Offered.Timings, clients) catch unreachable else null;
    defer if (timings) |all| {
        for (all) |*item| item.deinit(gpa);
        gpa.free(all);
    };

    var group: Io.Group = .init;
    for (workers, 0..) |*w, i| {
        // Bound memory and sorting across long sweeps at high concurrency.
        const reservoir = common.LatencyRecorder{
            .max_stored_samples = @min(250_000, 1_000_000 / clients),
            .rng = .init(driver.cfg.seed +% i),
        };
        if (timings) |all| all[i] = .{ .delay = reservoir, .request = reservoir };
        w.* = .{
            .lat = reservoir,
            .ttfb = reservoir,
            .io = io,
            .gpa = gpa,
            .port = server.port,
            .spec = spec,
            .stop_flag = &stop_flag,
            .fixed_requests = if (scheduled > 0) Offered.share(scheduled, clients, i) else fixed_per_client,
            .offered_rate = offered_rps_total,
            .offered_timings = if (timings) |all| &all[i] else null,
            .start_gate = &start_gate,
            .start_ts = undefined,
            .worker_index = i,
            .total_workers = clients,
        };
        group.concurrent(io, WorkerConfig.run, .{w}) catch {
            w.errors.connect += 1;
        };
    }

    // Start all workers together. Thread creation is outside measured time.
    {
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
    const tw = order.timeWait(io) catch null;

    var total_ok: u64 = 0;
    var attempts: usize = 0;
    var merged_timings: Offered.Aggregate = .{};
    defer merged_timings.deinit(gpa);
    var traffic: worker_mod.Traffic = .{};
    var app: worker_mod.App = .{};
    var total_reused: u64 = 0;
    var total_bytes: u64 = 0;
    var total_errs: common.ErrorsByStage = .{};
    var merged_lat: common.LatencyAggregate = .{};
    defer merged_lat.deinit(gpa);
    var merged_ttfb: common.LatencyAggregate = .{};
    defer merged_ttfb.deinit(gpa);

    var first_err: []const u8 = "";
    for (workers) |*w| {
        total_ok += w.successes;
        attempts += w.attempts;
        if (w.offered_timings) |times| merged_timings.mergeFrom(gpa, times);
        if (spec.traffic != null) traffic.add(w.traffic);
        if (spec.app != null) app.add(w.app);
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

    var is_ok = !merged_lat.lost_samples and !merged_ttfb.lost_samples and total_errs.total() == 0 and total_ok > 0 and (!spec.keep_alive or reuse_ok) and
        (scheduled == 0 or total_ok == scheduled);
    if (scheduled > 0 and total_ok != scheduled and first_err.len == 0) first_err = "missed_offered_load";
    if (measure_rates and (!merged_timings.complete(total_ok) or lat_sum.count != scheduled or attempts != scheduled)) {
        is_ok = false;
        if (first_err.len == 0) first_err = "incomplete_rate_samples";
    }
    if ((spec.traffic != null and !traffic.complete(total_ok)) or (spec.app != null and !app.complete(total_ok))) {
        is_ok = false;
        if (first_err.len == 0) first_err = "incomplete_route_mix";
    }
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
        .measurement_ms = duration_ms,
        .connection_limit = server.connection_limit,
        .idle_timeout_ms = server.idle_timeout_ms,
        .scheduled_requests = scheduled,
        .capacity_rps = if (measure_rates) driver.cfg.capacity_rps else null,
        .attempts = if (measure_rates) attempts else null,
        .missed_arrivals = if (measure_rates) scheduled -| attempts else null,
        .schedule_delay_us = if (measure_rates) merged_timings.delay.summarize() else null,
        .request_latency_us = if (measure_rates) merged_timings.request.summarize() else null,
        .traffic = if (spec.traffic != null) traffic else null,
        .app = if (spec.app != null) app else null,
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
        .server_cpu_ticks = after_srv.cpuTicksSince(before_srv),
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
    driver.emitPhase(target, failedPhase(driver, target, workload, phase, pair_id));
}

fn failedPhase(driver: *Driver, target: BuildTarget, workload: []const u8, phase: []const u8, pair_id: usize) PhaseRecord {
    return .{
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
        .time_wait = order.timeWait(driver.io) catch null,
        .ok = false,
    };
}

const health: WorkloadSpec = .{
    .name = "json",
    .req_headers = req_healthz_ka,
    .expected = .{ .exact = "{\"status\":\"ok\"}" },
};
const echo_body: *const [1024]u8 = &@as([1024]u8, @splat(0x5a));
const routes = [_]WorkloadSpec{
    health,
    .{
        .name = "echo",
        .req_headers = "POST /echo HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\nContent-Length: 1024\r\n\r\n",
        .req_body = echo_body,
        .expected = .{ .exact = echo_body },
    },
    .{
        .name = "multipart",
        .req_headers = multipart_req_head,
        .req_body = multipart_body,
        .expected = .{ .exact = "ok" },
    },
    .{
        .name = "download",
        .req_headers = "GET /download-64k HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n",
        .expected = .{ .repeat_byte = .{ .byte = 'x', .len = 64 * 1024 } },
    },
};

fn runActiveSuite(driver: *Driver, target: BuildTarget, pair_id: usize, suite: enum { json, traffic, app }) void {
    const clients = driver.cfg.active_clients orelse 8;
    var spec = health;
    // Use a separate key from core so both suites can run together.
    switch (suite) {
        .json => spec.name = "active_json",
        .traffic => {
            spec.name = "traffic_70_20_5_5";
            spec.traffic = &routes;
        },
        .app => {
            spec.name = "app";
            spec.app = &app_suite.routes;
        },
    }
    var srv = driver.spawnBuild(target, driver.cfg.idle_ms, @max(driver.cfg.max_conn, clients + 32), 5000, 5000, 10000) catch |err| {
        emitSpawnFailure(driver, target, spec.name, "measure", pair_id, err);
        return;
    };
    defer srv.stop(driver.io);
    if (suite == .app) {
        app_suite.preflight(driver.io, driver.gpa, srv.port) catch |err| {
            common.logStderr(driver.io, "[error] {s} app preflight failed: {s}\n", .{ target.name, @errorName(err) });
            var rec = failedPhase(driver, target, spec.name, "measure", pair_id);
            if (err == error.ExpectedAppRejection) rec.errors_by_stage = .{ .status = 1 };
            driver.emitPhase(target, rec);
            return;
        };
    }
    driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, clients, 0, null, 20, 0));
    driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, clients, 0, driver.cfg.duration_ms, null, 0));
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
            health,
            routes[@backingInt(worker_mod.Traffic.Kind.multipart)],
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

const WorkerSweep = struct {
    const Limit = struct {
        workers: usize,
        label: [20]u8 = undefined,
        len: usize = 0,
    };
    limits: [16]Limit = undefined,
    count: usize = 0,

    fn parse(input: []const u8) !WorkerSweep {
        var result: WorkerSweep = .{};
        var it = std.mem.splitScalar(u8, input, ',');
        while (it.next()) |token| {
            if (result.count == result.limits.len) return error.InvalidArgument;
            const n = if (std.mem.eql(u8, token, "auto")) 0 else try std.fmt.parseUnsigned(usize, token, 10);
            if (n > 512) return error.InvalidArgument;
            for (result.limits[0..result.count]) |item| if (item.workers == n) return error.InvalidArgument;
            const item = &result.limits[result.count];
            item.* = .{ .workers = n };
            const name = if (n == 0) try std.fmt.bufPrint(&item.label, "workers_auto", .{}) else try std.fmt.bufPrint(&item.label, "workers_{d}", .{n});
            item.len = name.len;
            result.count += 1;
        }
        return result;
    }

    fn run(grid: *const WorkerSweep, driver: *Driver, target: BuildTarget, pair_id: usize) void {
        const clients = driver.cfg.active_clients orelse 8;
        var spec = health;
        spec.name = "worker_json";
        var capacity = @max(driver.cfg.max_conn, clients + 32);
        for (grid.limits[0..grid.count]) |item| capacity = @max(capacity, item.workers);
        // Rotate the order within each pair. Give every cell a fresh process,
        // the same connection limit and a separately measured reference.
        for (0..grid.count) |i| {
            const item = &grid.limits[(i + pair_id) % grid.count];
            const phase = item.label[0..item.len];
            var build = target;
            if (std.mem.eql(u8, target.name, "candidate")) build.workers = item.workers;
            var srv = driver.spawnBuild(build, driver.cfg.idle_ms, capacity, 5000, 5000, 10000) catch |err| {
                emitSpawnFailure(driver, build, spec.name, phase, pair_id, err);
                continue;
            };
            defer srv.stop(driver.io);
            driver.emitPhase(build, runWorkloadPhase(driver, build, &srv, spec, "warmup", pair_id, clients, 0, null, 20, 0));
            driver.emitPhase(build, runWorkloadPhase(driver, build, &srv, spec, phase, pair_id, clients, 0, driver.cfg.duration_ms, null, 0));
        }
    }
};

test "full is additive regardless of suite order" {
    const first = try SuiteFlags.parse("app,workers,json,full");
    const last = try SuiteFlags.parse("full,app,workers,json");
    try std.testing.expectEqualDeep(first, last);
    try std.testing.expect(first.app and first.workers and first.json and first.traffic);
}

test "worker sweeps reject duplicate or unbounded settings and preserve labels" {
    const grid = try WorkerSweep.parse("auto,2,8");
    try std.testing.expectEqual(3, grid.count);
    try std.testing.expectEqualStrings("workers_8", grid.limits[2].label[0..grid.limits[2].len]);
    try std.testing.expectError(error.InvalidArgument, WorkerSweep.parse("auto,0"));
    try std.testing.expectError(error.InvalidArgument, WorkerSweep.parse("513"));
    try std.testing.expectError(error.InvalidArgument, WorkerSweep.parse("3,3"));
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
        .time_wait = order.timeWait(io) catch null,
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

        // Only reuse transactions contribute to latency. Each additional
        // round includes a real idle period and exercises every socket.
        const minimum = driver.cfg.idle_samples orelse if (driver.cfg.quick) @as(usize, 101) else 256;
        const rounds = (minimum + stage.peers - 1) / stage.peers;
        var idle_stat = before_srv;
        for (0..rounds) |round| {
            io.sleep(.fromMilliseconds(driver.cfg.idle_wait_ms), .awake) catch {};
            if (round + 1 == rounds) idle_stat = common.readProcStat(io, gpa, srv.pid);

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
        }
        const stage_end = Io.Timestamp.now(io, .awake);
        const after_srv = common.readProcStat(io, gpa, srv.pid);
        const after_cli = common.readSelfCpuUs();
        const elapsed_ms = @as(f64, @floatFromInt(@max(@as(i96, 1), stage_start.durationTo(stage_end).toNanoseconds()))) / 1_000_000.0;
        const srv_cpu_us = after_srv.cpu_us -| before_srv.cpu_us;
        const reuse_ok = open_count == stage.peers and reused == open_count * rounds and errs.total() == 0 and
            !lat.lost_samples and lat.count == reused;

        driver.emitPhase(target, .{
            .revision = driver.revision,
            .build = target.name,
            .mode = target.mode,
            .scheduler = target.scheduler,
            .workload = "idle_probe",
            .phase = stage.name,
            .idle_rounds = rounds,
            .idle_wait_ms = driver.cfg.idle_wait_ms,
            .idle_timeout_ms = driver.cfg.idle_ms,
            .connection_limit = srv.connection_limit,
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
            .server_cpu_ticks = after_srv.cpuTicksSince(before_srv),
            .cpu_us_per_req = if (successes > 0) @as(f64, @floatFromInt(srv_cpu_us)) / @as(f64, @floatFromInt(successes)) else 0,
            .client_cpu_us = after_cli -| before_cli,
            .rss_kib = idle_stat.rss_kib,
            .peak_rss_kib = idle_stat.peak_rss_kib,
            .threads = idle_stat.threads,
            .fds = idle_stat.fds,
            .initial_fds = srv.initial_stat.fds,
            .reuse_verified = reuse_ok,
            .time_wait = order.timeWait(io) catch null,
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
        .time_wait = order.timeWait(io) catch null,
        .ok = drained_stat.alive and drained_stat.fds <= srv.initial_stat.fds + 2,
    });
}

fn runSweepSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const levels = [_]struct { c: usize, phase: []const u8 }{
        .{ .c = 1, .phase = "c1" },
        .{ .c = 8, .phase = "c8" },
        .{ .c = 32, .phase = "c32" },
        .{ .c = 128, .phase = "c128" },
        .{ .c = 256, .phase = "c256" },
        .{ .c = 512, .phase = "c512" },
    };
    const srv_max_conn = @max(driver.cfg.max_conn, driver.cfg.sweep_max + 32);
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
    const dur: u64 = if (driver.cfg.quick) 400 else driver.cfg.duration_ms;
    for (levels) |lvl| {
        if (lvl.c > driver.cfg.sweep_max) break;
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

const RateSweep = struct {
    const workload = "rate_json";
    const percentages = [_]u64{ 25, 50, 75, 90, 100, 110 };
    // Labels live until all paired summaries have been emitted.
    const Point = struct {
        rate: u64,
        label: [24]u8 = undefined,
        len: usize = 0,
    };
    points: [16]Point = undefined,
    count: usize = 0,

    fn add(self: *RateSweep, rate: u64, duration_ms: u64) !void {
        // The schedule has nanosecond resolution.
        if (rate > std.time.ns_per_s or self.count == self.points.len) return error.InvalidArgument;
        _ = try Offered.count(rate, duration_ms);
        for (self.points[0..self.count]) |item| if (item.rate == rate) return error.InvalidArgument;
        const item = &self.points[self.count];
        item.* = .{ .rate = rate };
        item.len = (try std.fmt.bufPrint(&item.label, "rps_{d}", .{rate})).len;
        self.count += 1;
    }

    fn parse(cfg: Config) !RateSweep {
        var result: RateSweep = .{};
        if (cfg.capacity_rps) |capacity| {
            if (cfg.rates != null or capacity < 10 or capacity > std.time.ns_per_s) return error.InvalidArgument;
            for (percentages) |pct| try result.add(capacity * pct / 100, cfg.duration_ms);
        } else {
            var it = std.mem.splitScalar(u8, cfg.rates orelse return error.InvalidArgument, ',');
            while (it.next()) |token| {
                const rate = std.fmt.parseUnsigned(u64, token, 10) catch return error.InvalidArgument;
                try result.add(rate, cfg.duration_ms);
            }
        }
        return result;
    }

    fn run(grid: *const RateSweep, driver: *Driver, target: BuildTarget, pair_id: usize) void {
        const cfg = driver.cfg;
        const clients = cfg.offered_clients;
        const max_conn = @max(cfg.max_conn, clients + 32);
        var spec = health;
        spec.name = workload;
        // Rotate which rate goes first. All targets use the same order per pair.
        for (0..grid.count) |i| {
            const point = &grid.points[(i + pair_id) % grid.count];
            const phase = point.label[0..point.len];
            var srv = driver.spawnBuild(target, cfg.idle_ms, max_conn, 5000, 5000, 10000) catch |err| {
                common.logStderr(driver.io, "[error] failed to spawn {s} for {s}/{s} ({s})\n", .{ target.name, workload, phase, @errorName(err) });
                var failed = failedPhase(driver, target, workload, phase, pair_id);
                failed.clients = clients;
                failed.measurement_ms = cfg.duration_ms;
                failed.capacity_rps = cfg.capacity_rps;
                failed.offered_rps = point.rate;
                failed.scheduled_requests = Offered.count(point.rate, cfg.duration_ms) catch unreachable;
                failed.attempts = 0;
                failed.missed_arrivals = failed.scheduled_requests;
                failed.schedule_delay_us = .{};
                failed.request_latency_us = .{};
                driver.emitPhase(target, failed);
                continue;
            };
            defer srv.stop(driver.io);
            driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, clients, 0, null, 15, 0));
            driver.emitPhase(target, runWorkloadPhase(driver, target, &srv, spec, phase, pair_id, clients, 0, cfg.duration_ms, null, point.rate));
        }
    }
};

test "capacity sweep scales once and validates every schedule before spawning" {
    const t = std.testing;
    const grid = try RateSweep.parse(.{ .capacity_rps = 123 });
    try t.expectEqual(6, grid.count);
    for (grid.points[0..grid.count], [_]u64{ 30, 61, 92, 110, 123, 135 }) |p, expected| try t.expectEqual(expected, p.rate);
    try t.expectEqualStrings("rps_135", grid.points[5].label[0..grid.points[5].len]);
    try t.expectError(error.InvalidArgument, RateSweep.parse(.{ .rates = "5", .duration_ms = 0 }));
    try t.expectError(error.InvalidArgument, RateSweep.parse(.{ .capacity_rps = std.math.maxInt(u64) }));
    try t.expectError(error.InvalidArgument, RateSweep.parse(.{ .capacity_rps = 1_000_000_000 }));
    try t.expectError(error.InvalidArgument, RateSweep.parse(.{ .rates = "1,01" }));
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

fn runStartup(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const idle_ms = 2000;
    const samples = driver.cfg.startup_samples orelse if (driver.cfg.quick) @as(usize, startup.min_samples) else 128;
    var trial: startup.Trial = .{};
    defer trial.deinit(driver.gpa);
    var cold = target;
    cold.startup = true;
    var failure: ?anyerror = null;
    for (0..samples) |_| {
        trial.stage = .connect;
        var server = driver.spawnBuild(cold, idle_ms, driver.cfg.max_conn, 5000, 5000, 10000) catch |err| {
            failure = err;
            break;
        };
        defer server.stop(driver.io);
        trial.sample(driver.io, driver.gpa, &server, req_healthz_close) catch |err| {
            failure = err;
            break;
        };
    }

    const meta = trial.metadata(samples);
    if (failure) |err| {
        if (err == error.Timeout) trial.stage = .timeout;
        common.logStderr(driver.io, "[error] {s} startup pair {d} after {d} starts: {s} ({s})\n", .{
            target.name, pair_id, trial.measurements[1].latency.count, @errorName(err), @tagName(trial.stage),
        });
    }
    const tw = order.timeWait(driver.io) catch null;
    for (&trial.measurements, [_][]const u8{ startup.first, startup.followup }) |*s, workload| {
        const elapsed_ms = @as(f64, @floatFromInt(s.elapsed_ns)) / 1_000_000.0;
        const lat = s.latency.summarize();
        const ttfb = s.ttfb.summarize();
        var rec = PhaseRecord{
            .revision = driver.revision,
            .build = target.name,
            .mode = target.mode,
            .scheduler = target.scheduler,
            .workload = workload,
            .phase = "measure",
            .seed = driver.cfg.seed,
            .paired_run_id = pair_id,
            .clients = 1,
            .idle_peers = 0,
            .startup = meta,
            .connection_limit = target.connectionLimit(driver.cfg.max_conn),
            .idle_timeout_ms = idle_ms,
            .scheduled_requests = samples,
            .elapsed_ms = elapsed_ms,
            .successes = lat.count,
            .errors_by_stage = .{},
            .bytes = lat.count * startup.body.len,
            .rps = if (elapsed_ms > 0) @as(f64, @floatFromInt(lat.count)) * 1000 / elapsed_ms else 0,
            .latency_us = lat,
            .ttfb_p50_us = ttfb.p50,
            .ttfb_p99_us = ttfb.p99,
            // Process snapshots between launch and the first two requests
            // would warm the process. Resource metrics are unavailable.
            .server_cpu_us = 0,
            .cpu_us_per_req = 0,
            .client_cpu_us = 0,
            .rss_kib = 0,
            .peak_rss_kib = 0,
            .threads = 0,
            .fds = 0,
            .initial_fds = 0,
            .reuse_verified = false,
            .time_wait = tw,
        };
        rec.ok = failure == null and meta.valid(rec);
        if (failure != null) {
            inline for (@typeInfo(common.FailStage).@"enum".field_names) |name| {
                if (trial.stage == @field(common.FailStage, name)) @field(rec.errors_by_stage, name) = 1;
            }
        }
        driver.emitPhase(target, rec);
    }
}

fn runEdgeSuiteForTarget(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const io = driver.io;
    const gpa = driver.gpa;

    // These workloads share a fresh server for sustained reuse, forced close, slow upload, slow reader, recovery.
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
            .server_cpu_ticks = after_srv.cpuTicksSince(before_srv),
            .cpu_us_per_req = if (ok_n > 0) @as(f64, @floatFromInt(srv_cpu)) / @as(f64, @floatFromInt(ok_n)) else 0,
            .client_cpu_us = common.readSelfCpuUs() -| before_cli,
            .rss_kib = after_srv.rss_kib,
            .peak_rss_kib = after_srv.peak_rss_kib,
            .threads = after_srv.threads,
            .fds = after_srv.fds,
            .initial_fds = srv.initial_stat.fds,
            .reuse_verified = true,
            .time_wait = order.timeWait(io) catch null,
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
            .server_cpu_ticks = after_srv.cpuTicksSince(before_srv),
            .cpu_us_per_req = if (ok_n > 0) @as(f64, @floatFromInt(srv_cpu)) / @as(f64, @floatFromInt(ok_n)) else 0,
            .client_cpu_us = common.readSelfCpuUs() -| before_cli,
            .rss_kib = after_srv.rss_kib,
            .peak_rss_kib = after_srv.peak_rss_kib,
            .threads = after_srv.threads,
            .fds = after_srv.fds,
            .initial_fds = srv.initial_stat.fds,
            .reuse_verified = true,
            .time_wait = order.timeWait(io) catch null,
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

fn runStreamingDownloads(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const clients: usize = 4;
    const matched = driver.cfg.matched_downloads;
    for (download.cases) |sc| {
        if (!matched and sc.source == .fixed) continue;
        const path = sc.route(matched, target.streaming);
        const n = if (driver.cfg.quick) sc.quick_n else sc.default_n;
        const timed = driver.cfg.stream_duration_ms != 0 and sc.source != .slow;
        const meta: ?download.Metadata = if (matched) .{
            .source = sc.source,
            .path = path,
            .payload_bytes = sc.len,
            .duration_ms = if (timed) driver.cfg.stream_duration_ms else null,
            .requests_per_client = if (timed) null else n,
        } else null;
        // A fresh process per source and size isolates resident memory.
        var srv = driver.spawnBuild(target, 5000, driver.cfg.max_conn, 5000, 5000, 30000) catch |err| {
            common.logStderr(driver.io, "[error] {s} {s} spawn failed ({s})\n", .{ target.name, sc.name, @errorName(err) });
            var failed = failedPhase(driver, target, sc.name, "measure", pair_id);
            failed.download = meta;
            driver.emitPhase(target, failed);
            continue;
        };
        defer srv.stop(driver.io);
        var buf: [128]u8 = undefined;
        const spec = WorkloadSpec{
            .name = sc.name,
            .req_headers = std.fmt.bufPrint(&buf, "GET {s} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n", .{path}) catch unreachable,
            .expected = .{ .repeat_byte = .{ .byte = 'x', .len = sc.len } },
            .keep_alive = true,
            .timeout_ms = 30000,
        };
        var warm = runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, 1, 0, null, 1, 0);
        warm.download = meta;
        if (warm.download) |*m| {
            m.duration_ms = null;
            m.requests_per_client = 1;
        }
        driver.emitPhase(target, warm);
        if (matched and !warm.ok) {
            var failed = failedPhase(driver, target, sc.name, "measure", pair_id);
            failed.errors_by_stage = .{ .body = 1 };
            failed.download = meta;
            driver.emitPhase(target, failed);
            continue;
        }
        var meas = runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, clients, 0, if (timed) driver.cfg.stream_duration_ms else null, if (timed) null else n, 0);
        meas.download = meta;
        if (meas.ok and !verifyPostTransferRecovery(driver.io, driver.gpa, &srv)) {
            meas.ok = false;
            meas.errors_by_stage.reuse += 1;
            common.logStderr(driver.io, "[warn] build={s} workload={s} post-transfer recovery failed\n", .{ target.name, sc.name });
        }
        driver.emitPhase(target, meas);
    }
}

fn checkUploadFixture(driver: *Driver, target: BuildTarget) !void {
    var srv = try driver.spawnBuild(target, 5000, driver.cfg.max_conn, 5000, 30000, 30000);
    defer srv.stop(driver.io);
    try upload.checkCorruption(driver.io, driver.gpa, srv.port);
}

fn setUploadStats(rec: *PhaseRecord, meta: upload.Metadata) void {
    rec.upload = meta;
    // Use the body of each accepted request, including its multipart framing.
    rec.bytes = rec.successes * @as(u64, meta.body_bytes);
    const gib = @as(f64, @floatFromInt(rec.bytes)) / (1024.0 * 1024.0 * 1024.0);
    rec.cpu_us_per_gib = if (gib > 0) @as(f64, @floatFromInt(rec.server_cpu_us)) / gib else 0;
}

fn runUpload(driver: *Driver, target: BuildTarget, pair_id: usize, case: upload.Case, meta: upload.Metadata) !void {
    if (meta.matched and meta.corruption_rejected != true) return error.FailedCorruptionCheck;
    const body = try case.makeBody(driver.gpa);
    defer driver.gpa.free(body);
    var headers: [256]u8 = undefined;
    const spec = WorkloadSpec{
        .name = case.name,
        .req_headers = case.request(&headers, meta.path),
        .req_body = body,
        .expected = .{ .exact = case.expected },
        .timeout_ms = 30000,
    };
    var srv = try driver.spawnBuild(target, 5000, driver.cfg.max_conn, 5000, 30000, 30000);
    defer srv.stop(driver.io);

    var warm = runWorkloadPhase(driver, target, &srv, spec, "warmup", pair_id, 1, 0, null, 1, 0);
    var warm_meta = meta;
    warm_meta.duration_ms = null;
    warm_meta.requests_per_client = 1;
    setUploadStats(&warm, warm_meta);
    driver.emitPhase(target, warm);
    if (!warm.ok) return error.UploadWarmupFailed;

    var meas = runWorkloadPhase(driver, target, &srv, spec, "measure", pair_id, 4, 0, meta.duration_ms, meta.requests_per_client, 0);
    setUploadStats(&meas, meta);
    if (meas.ok and !verifyPostTransferRecovery(driver.io, driver.gpa, &srv)) {
        meas.ok = false;
        meas.errors_by_stage.reuse += 1;
    }
    driver.emitPhase(target, meas);
}

fn runUploads(driver: *Driver, target: BuildTarget, pair_id: usize) void {
    const cfg = driver.cfg;
    for (upload.cases) |case| {
        const path = case.route(target.streaming, cfg.matched_uploads) orelse continue;
        const meta = upload.Metadata{
            .path = path,
            .file_bytes = case.size,
            .body_bytes = case.bodyLen(),
            .matched = cfg.matched_uploads,
            .corruption_rejected = target.corruption_rejected,
            .duration_ms = cfg.upload_duration_ms,
            .requests_per_client = if (cfg.upload_duration_ms != null) null else if (cfg.quick) case.quick_n else case.default_n,
        };
        runUpload(driver, target, pair_id, case, meta) catch |err| {
            common.logStderr(driver.io, "[error] build={s} upload={s} pair={d}: {s}\n", .{ target.name, case.name, pair_id, @errorName(err) });
            var failed = failedPhase(driver, target, case.name, "measure", pair_id);
            if (err == error.FailedCorruptionCheck or err == error.UploadWarmupFailed)
                failed.errors_by_stage = .{ .body = 1 };
            failed.upload = meta;
            driver.emitPhase(target, failed);
        };
    }
}

// ============================================================================
// Paired Summary Computation & Markdown Tables
// ============================================================================

const WorkloadKey = struct {
    status: []const u8 = "unknown",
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

const SamplePair = [2]?*const StoredSample;
const Diagnostics = struct {
    effect: order.Effect = .{},
    request_p99_us: ?common.RatioStats = null,
};

// Use the same matched IDs as the order check. Report no interval if a
// target missed any rate point in this comparison, including the final pair.
fn pairedRequestP99(gpa: Allocator, pairs: []const SamplePair, seed: u64) !?common.RatioStats {
    if (pairs.len < 2) return null;
    const values = try gpa.alloc(f64, 2 * pairs.len);
    defer gpa.free(values);
    for (pairs, 0..) |pair, i| {
        for (pair, 0..) |maybe, side| {
            const sample = maybe orelse return null;
            if (sample.request_p99_us == 0) return null;
            values[side * pairs.len + i] = @floatFromInt(sample.request_p99_us);
        }
    }
    const stats = common.computePairedRatioStats(gpa, values[0..pairs.len], values[pairs.len..], 1, seed);
    if (stats.pairs != pairs.len or stats.ci95_low <= 0) return null;
    return stats;
}

fn pairedDiagnostics(driver: *Driver, key: WorkloadKey, base_name: []const u8, seed: u64) !Diagnostics {
    if (std.mem.eql(u8, base_name, "candidate")) return .{};
    const by_pair = try driver.gpa.alloc(SamplePair, driver.cfg.pairs);
    defer driver.gpa.free(by_pair);
    @memset(by_pair, .{ null, null });
    for (driver.samples.items) |*s| {
        if (!s.ok or !std.mem.eql(u8, s.workload, key.workload) or !std.mem.eql(u8, s.phase, key.phase)) continue;
        if (std.mem.eql(u8, s.build, base_name)) by_pair[s.paired_run_id][0] = s;
        if (std.mem.eql(u8, s.build, "candidate")) by_pair[s.paired_run_id][1] = s;
    }
    var observations: std.ArrayList(order.Observation) = .empty;
    defer observations.deinit(driver.gpa);
    for (by_pair) |pair| {
        const b = pair[0] orelse continue;
        const c = pair[1] orelse continue;
        try observations.append(driver.gpa, .{
            .baseline_first = b.order_index < c.order_index,
            .rps_ratio = if (b.rps > 0) c.rps / b.rps else 0,
            .p99_ratio = if (b.p99_us > 0) c.p99_us / b.p99_us else 0,
        });
    }
    return .{
        .effect = try order.inspect(driver.gpa, observations.items),
        .request_p99_us = if (std.mem.eql(u8, key.workload, RateSweep.workload))
            try pairedRequestP99(driver.gpa, by_pair, seed)
        else
            null,
    };
}

test "paired request p99 matches run IDs and requires complete positive values" {
    const t = std.testing;
    var driver: Driver = .{
        .io = t.io,
        .gpa = t.allocator,
        .cfg = .{ .pairs = 3 },
        .placement = undefined,
        .tw_limit = null,
        .revision = "test",
        .out = .{ .io = t.io },
    };
    defer driver.deinit();
    const key: WorkloadKey = .{ .workload = "rate_json", .phase = "rps_1000" };
    var sample = std.mem.zeroes(StoredSample);
    sample.workload = key.workload;
    sample.phase = key.phase;
    sample.ok = true;
    sample.p99_us = 400;
    sample.rps = 1000;
    for ([_]u64{ 10, 100, 50, 25, 30, 200 }, [_]usize{ 0, 1, 2, 2, 0, 1 }, 0..) |p99, id, i| {
        sample.build = if (i < 3) "baseline" else "candidate";
        sample.paired_run_id = id;
        sample.request_p99_us = p99;
        try driver.samples.append(t.allocator, sample);
    }
    const result = (try pairedDiagnostics(&driver, key, "baseline", 42)).request_p99_us.?;
    try t.expectEqual(3, result.pairs);
    try t.expectEqual(50, result.baseline_median);
    try t.expectEqual(30, result.candidate_median);
    try t.expectEqual(2, result.ratio_median);
    try t.expectEqual(0.5, result.ci95_low);
    try t.expectEqual(3, result.ci95_high);
    try t.expect((try pairedDiagnostics(&driver, key, "candidate", 42)).request_p99_us == null);
    driver.samples.items[5].ok = false;
    try t.expect((try pairedDiagnostics(&driver, key, "baseline", 42)).request_p99_us == null);
    driver.samples.items[5].ok = true;
    driver.samples.items[4].request_p99_us = 0;
    try t.expect((try pairedDiagnostics(&driver, key, "baseline", 42)).request_p99_us == null);
}

fn emitSummariesAndTables(driver: *Driver, suites: SuiteFlags, base_name: []const u8) !void {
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
        if (!found) try keys.append(gpa, .{ .workload = s.workload, .phase = s.phase });
    }

    // Emit NDJSON summary record for every (workload, phase).
    for (keys.items, 0..) |*entry, idx| {
        const k = entry.*;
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
        const is_upload = std.mem.startsWith(u8, k.workload, "stream_upload_");
        const is_download = !is_upload and std.mem.startsWith(u8, k.workload, "stream_");
        const cpu_gib_s = if (is_upload or is_download)
            collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "cpu_us_per_gib", 1.0, @as(u64, idx) * 17 + 2, &b_fails, &c_fails, &pairs_total)
        else
            null;

        const diag = try pairedDiagnostics(driver, k, base_name, driver.cfg.seed ^ (idx * 17 + 11));
        const effect = diag.effect;
        if (effect.sensitive) common.logStderr(io, "[warn] {s}/{s} vs {s} depends on run order\n", .{ k.workload, k.phase, base_name });
        const limited = for (driver.samples.items) |sample| {
            if (sample.host_limited and std.mem.eql(u8, sample.workload, k.workload) and std.mem.eql(u8, sample.phase, k.phase) and
                (std.mem.eql(u8, sample.build, base_name) or std.mem.eql(u8, sample.build, "candidate"))) break true;
        } else false;
        const any_inc = limited or effect.sensitive or rps_s.pairs < driver.cfg.pairs or rps_s.inconclusive or (!std.mem.startsWith(u8, k.workload, "startup_") and cpu_s.inconclusive) or p99_s.inconclusive;
        const notes: []const u8 = if (c_fails > 0)
            "candidate_failures"
        else if (b_fails > 0)
            "baseline_failures_retained"
        else if (limited)
            "host_limited"
        else if (effect.sensitive)
            "order_sensitive"
        else if (rps_s.pairs < 2)
            "single_pair_ci_inconclusive"
        else if (any_inc)
            "ci_straddles_target"
        else
            "ok";

        entry.status = notes;
        driver.out.emit(gpa, SummaryRecord{
            .order_effect = effect,
            .order_sensitive = effect.sensitive,
            .host_limited = limited,
            .matched_downloads = is_download and driver.cfg.matched_downloads,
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
            .matched_uploads = is_upload and driver.cfg.matched_uploads,
            .cpu_us_per_gib = cpu_gib_s,
            .p99_us = p99_s,
            .request_p99_us = diag.request_p99_us,
            .ttfb_p99_us = ttfb_s,
            .startup = if (std.mem.eql(u8, k.workload, startup.first)) .{
                .launch_to_connect_p50_us = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "launch_to_connect_p50_us", 1.0, idx * 17 + 7, &b_fails, &c_fails, &pairs_total),
                .launch_to_connect_p99_us = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "launch_to_connect_p99_us", 1.0, idx * 17 + 8, &b_fails, &c_fails, &pairs_total),
                .launch_to_response_p50_us = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "launch_to_response_p50_us", 1.0, idx * 17 + 9, &b_fails, &c_fails, &pairs_total),
                .launch_to_response_p99_us = collectPairedMetric(driver, base_name, "candidate", k.workload, k.phase, "launch_to_response_p99_us", 1.0, idx * 17 + 10, &b_fails, &c_fails, &pairs_total),
            } else null,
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
            const status = for (keys.items) |k| {
                if (std.mem.eql(u8, k.workload, row.key) and std.mem.eql(u8, k.phase, "measure")) break k.status;
            } else "missing";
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
            const status: []const u8 = if (c_err > 0) "CAND_ERR" else if (b_err > 0) "BASE_ERR" else k.status;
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
    if (suites.streaming or suites.uploads or suites.downloads) {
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
            const status: []const u8 = if (c_fail > 0) "CAND_FAIL" else if (b_fail > 0) "BASE_FAIL" else k.status;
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
    if (suites.mixed or suites.sweep or suites.workers or suites.offered or suites.rates or suites.edge or suites.json or suites.traffic or suites.app or suites.startup) {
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
            const status: []const u8 = if (cf > 0) "CAND_FAIL" else if (bf > 0) "BASE_FAIL" else k.status;
            if (std.mem.startsWith(u8, k.workload, "startup_")) {
                common.logStderr(io, "| {s} | {s} | {d:.1} -> {d:.1} | N/A | {d:.0} -> {d:.0} | N/A | {s} |\n", .{
                    k.workload, k.phase, rps_s.baseline_median, rps_s.candidate_median, p99_s.baseline_median, p99_s.candidate_median, status,
                });
                continue;
            }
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
    return run(init, false);
}

pub fn run(init: std.process.Init, subcommand: bool) !void {
    const io = init.io;
    const gpa = init.gpa;

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.next();
    if (subcommand) _ = args.next();

    var cfg = Config{};
    var has_worker_limit = false;
    var has_scheduler = false;
    var has_rate = false;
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
            has_scheduler = true;
            cfg.candidate_scheduler = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--candidate-workers")) {
            has_worker_limit = true;
            cfg.candidate_workers = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--worker-sweep")) {
            cfg.worker_sweep = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--idle-samples")) {
            cfg.idle_samples = try std.fmt.parseUnsigned(usize, try nextArg(&args, arg), 10);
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
        } else if (std.mem.eql(u8, arg, "--client-cpus")) {
            cfg.client_cpus = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--server-cpus")) {
            cfg.server_cpus = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--startup-samples")) {
            cfg.startup_samples = std.fmt.parseUnsigned(usize, try nextArg(&args, arg), 10) catch return error.InvalidArgument;
            if (cfg.startup_samples.? < startup.min_samples or cfg.startup_samples.? > startup.max_samples) return error.InvalidArgument;
        } else if (std.mem.eql(u8, arg, "--sweep-max")) {
            cfg.sweep_max = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
            if (cfg.sweep_max != 128 and cfg.sweep_max != 256 and cfg.sweep_max != 512) return error.InvalidArgument;
        } else if (std.mem.eql(u8, arg, "--matched-downloads")) {
            cfg.matched_downloads = true;
        } else if (std.mem.eql(u8, arg, "--matched-uploads")) {
            cfg.matched_uploads = true;
        } else if (std.mem.eql(u8, arg, "--baseline-stream-window")) {
            cfg.baseline_stream_window = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--stream-duration-ms")) {
            cfg.stream_duration_ms = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--revision")) {
            cfg.revision = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--seed")) {
            cfg.seed = try std.fmt.parseInt(u64, try nextArg(&args, arg), 0);
        } else if (std.mem.eql(u8, arg, "--order")) {
            const value = try nextArg(&args, arg);
            cfg.randomized = std.mem.eql(u8, value, "randomized");
            if (!cfg.randomized and !std.mem.eql(u8, value, "alternating")) return error.InvalidArgument;
        } else if (std.mem.eql(u8, arg, "--cooldown-ms")) {
            cfg.cooldown_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--max-time-wait")) {
            cfg.max_time_wait = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--settle-timeout-ms")) {
            cfg.settle_timeout_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--pairs")) {
            cfg.pairs = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
            cfg.pairs_set = true;
        } else if (std.mem.eql(u8, arg, "--duration-ms")) {
            cfg.duration_ms = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
            cfg.duration_set = true;
        } else if (std.mem.eql(u8, arg, "--suite")) {
            cfg.suite_spec = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--rate")) {
            has_rate = true;
            cfg.offered_rate = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--rates")) {
            if (cfg.rates != null) return error.InvalidArgument;
            cfg.rates = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--capacity-rps")) {
            if (cfg.capacity_rps != null) return error.InvalidArgument;
            cfg.capacity_rps = std.fmt.parseUnsigned(u64, try nextArg(&args, arg), 10) catch return error.InvalidArgument;
        } else if (std.mem.eql(u8, arg, "--offered-clients")) {
            cfg.offered_clients = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--active-clients")) {
            cfg.active_clients = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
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

    if (cfg.pairs == 0 or cfg.pairs > 1000 or cfg.offered_clients == 0 or cfg.offered_clients > 1024 or
        cfg.duration_ms > 86_400_000 or cfg.stream_duration_ms > 86_400_000 or
        !(suites.rates or suites.workers or suites.json or suites.traffic or suites.app or suites.core or suites.idle or suites.sweep or suites.mixed or suites.offered or suites.edge or suites.startup or suites.streaming or suites.uploads or suites.downloads))
        return error.InvalidArgument;
    if (!suites.rates and (cfg.rates != null or cfg.capacity_rps != null)) return error.InvalidArgument;
    if (suites.rates and has_rate and !suites.offered) return error.InvalidArgument;
    const rate_grid = if (suites.rates) RateSweep.parse(cfg) catch {
        common.logStderr(io, "--suite rates requires --rates (1 to 16 distinct positive integers) or --capacity-rps (at least 10)\n", .{});
        return error.InvalidArgument;
    } else RateSweep{};
    if (cfg.active_clients) |n| {
        if (n == 0 or n > 512 or !(suites.workers or suites.json or suites.traffic or suites.app)) return error.InvalidArgument;
    }
    if (suites.app and (cfg.duration_ms == 0 or !std.mem.eql(u8, cfg.candidate_mode, "web") or
        (cfg.baseline_bin != null and !std.mem.eql(u8, cfg.baseline_mode, "web"))))
    {
        common.logStderr(io, "--suite app requires web mode and a nonzero duration\n", .{});
        return error.InvalidArgument;
    }
    if (cfg.idle_samples) |n| if (!suites.idle or n < 101 or n > 4096) return error.InvalidArgument;
    if (suites.idle and (cfg.idle_max_peers == 0 or cfg.idle_max_peers > 65536)) return error.InvalidArgument;
    if (cfg.worker_sweep != null and !suites.workers) return error.InvalidArgument;
    if (suites.workers) {
        if (has_worker_limit or (has_scheduler and !std.mem.eql(u8, cfg.candidate_scheduler, "epoll"))) return error.InvalidArgument;
        cfg.candidate_scheduler = "epoll";
    }
    const worker_grid = WorkerSweep.parse(cfg.worker_sweep orelse "auto,1,2,4,8,16") catch return error.InvalidArgument;
    if (cfg.startup_samples != null and !suites.startup and !suites.edge) return error.InvalidArgument;
    if (suites.downloads) {
        cfg.matched_downloads = true;
        if (cfg.duration_set and cfg.stream_duration_ms == 0) cfg.stream_duration_ms = cfg.duration_ms;
    }
    if (cfg.matched_downloads and ((!suites.downloads and !suites.streaming) or
        !std.mem.eql(u8, cfg.candidate_mode, "web") or (cfg.baseline_bin != null and !std.mem.eql(u8, cfg.baseline_mode, "web"))))
    {
        common.logStderr(io, "matched downloads require web mode and the downloads or streaming suite\n", .{});
        return error.InvalidArgument;
    }
    if (cfg.matched_uploads and !suites.streaming and !suites.uploads) {
        common.logStderr(io, "--matched-uploads requires --suite uploads, --suite streaming or --full\n", .{});
        return error.InvalidArgument;
    }
    // Preserve the historical fixed upload counts for the legacy streaming suite.
    if (cfg.stream_duration_ms != 0 and (cfg.matched_uploads or suites.uploads)) {
        cfg.upload_duration_ms = cfg.stream_duration_ms;
    } else if (suites.uploads and cfg.duration_set) {
        if (cfg.duration_ms == 0) return error.InvalidArgument;
        cfg.upload_duration_ms = cfg.duration_ms;
    }
    _ = try Offered.count(cfg.offered_rate, if (cfg.quick) 500 else cfg.duration_ms);

    const cand_bin = cfg.candidate_bin orelse {
        common.logStderr(io, "error: --candidate-bin is required\n", .{});
        return error.MissingCandidateBin;
    };

    const placement = try host.Placement.init(cfg.client_cpus, cfg.server_cpus);
    defer placement.restore();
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
            .workers = 32,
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
        .rate_sweep = if (suites.rates) .{ .points = rate_grid.count, .targets = targets.items.len, .pairs = cfg.pairs } else null,
        .placement = placement,
        .tw_limit = host.timeWaitLimit(io),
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

    const plan = try order.schedule(gpa, targets.items.len, cfg.pairs, cfg.seed, cfg.randomized);
    defer gpa.free(plan);
    if (cfg.matched_uploads) {
        for (targets.items) |*target| {
            checkUploadFixture(&driver, target.*) catch |err| {
                common.logStderr(io, "[error] {s} failed the matched upload precheck: {s}\n", .{ target.name, @errorName(err) });
                target.corruption_rejected = false;
                continue;
            };
            target.corruption_rejected = true;
        }
    }
    for (plan, 0..) |positions, pair_id| {
        for (positions[0..targets.items.len], 0..) |idx, step| {
            if (cfg.cooldown_ms != 0 and (pair_id != 0 or step != 0))
                try io.sleep(.fromMilliseconds(cfg.cooldown_ms), .awake);
            if (cfg.max_time_wait != null) _ = try order.settle(io, cfg.max_time_wait, cfg.settle_timeout_ms);
            const target = targets.items[idx];
            driver.order_index = step;
            common.logStderr(io, "--- pair {d}/{d}, position {d}, {s} ---\n", .{ pair_id + 1, cfg.pairs, step + 1, target.name });
            if (suites.core) runCoreSuiteForTarget(&driver, target, pair_id);
            if (suites.json) runActiveSuite(&driver, target, pair_id, .json);
            if (suites.traffic) runActiveSuite(&driver, target, pair_id, .traffic);
            if (suites.app) runActiveSuite(&driver, target, pair_id, .app);
            if (suites.idle) runIdleProbeForTarget(&driver, target, pair_id);
            if (suites.sweep) runSweepSuiteForTarget(&driver, target, pair_id);
            if (suites.workers) worker_grid.run(&driver, target, pair_id);
            if (suites.mixed) runMixedSuiteForTarget(&driver, target, pair_id);
            if (suites.offered) runOfferedSuiteForTarget(&driver, target, pair_id);
            if (suites.rates) rate_grid.run(&driver, target, pair_id);
            if (suites.startup or suites.edge) runStartup(&driver, target, pair_id);
            if (suites.edge) runEdgeSuiteForTarget(&driver, target, pair_id);
            if (suites.streaming or suites.downloads) runStreamingDownloads(&driver, target, pair_id);
            if (suites.streaming or suites.uploads) runUploads(&driver, target, pair_id);
        }
    }

    // Keep the same candidate samples for both paired comparisons. Each
    // baseline can fail independently and has its own throughput target.
    if (cfg.httpz_bin != null) try emitSummariesAndTables(&driver, suites, "httpz");
    if (cfg.baseline_bin != null) try emitSummariesAndTables(&driver, suites, "baseline");
    if (cfg.httpz_bin == null and cfg.baseline_bin == null) try emitSummariesAndTables(&driver, suites, "candidate");

    if (driver.out.failed) return error.OutputFailed;
    if (driver.matched_download_failed) return error.MatchedDownloadFailed;
    if (driver.matched_upload_failed) return error.MatchedUploadFailed;
    if (driver.app_failed) return error.AppBenchmarkFailed;
    if (driver.rate_failed) return error.RateSweepFailed;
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

test "startup uses two independent checked requests per process" {
    const t = std.testing;
    var trial: startup.Trial = .{};
    defer trial.deinit(t.allocator);
    const argv = &.{ @import("test_bins").fixture, "--port", "0" };
    var server = try common.ManagedServer.spawnReady(t.io, argv, null, null);
    defer server.stop(t.io);
    try trial.sample(t.io, t.allocator, &server, req_healthz_close);
    for (trial.measurements) |s| {
        try t.expectEqual(1, s.latency.count);
        try t.expectEqual(1, s.ttfb.count);
    }
    const meta = trial.metadata(1);
    try t.expect(meta.launch_to_response_us.p50 >= meta.launch_to_connect_us.p50);
    const missing = "GET /missing HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    try t.expectError(error.InvalidStartupResponse, trial.sample(t.io, t.allocator, &server, missing));
    try t.expectEqual(common.FailStage.status, trial.stage);
    try t.expectEqual(1, trial.measurements[0].latency.count);
}
