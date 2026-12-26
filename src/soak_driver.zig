//! Mixed soak & lifecycle verification harness (Step 5).
//! Exercises connect/use/drain cycles, overload bursts, slow readers, idle keep-alive sockets,
//! continuous JSON traffic, and long-lived /upgrade sessions, verifying FD/RSS/thread/CPU recovery.
const std = @import("std");
const builtin = @import("builtin");
const common = @import("common.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;

const req_healthz_ka = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n\r\n";
const req_healthz_close = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
const req_metrics_close = "GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
const req_download_close = "GET /download HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";

const SoakConfig = struct {
    server_bin: ?[]const u8 = null,
    mode: []const u8 = "web",
    scheduler: []const u8 = "threaded",
    max_conn: usize = 64,
    workers: usize = 0,
    idle_ms: u32 = 1000,
    header_ms: u32 = 3000,
    body_ms: u32 = 5000,
    write_ms: u32 = 5000,
    overload: []const u8 = "unavailable",
    cycles: usize = 10,
    cycles_set: bool = false,
    duration_s: u64 = 30,
    duration_set: bool = false,
    idle_check_s: u64 = 2,
    idle_check_set: bool = false,
    fd_tolerance: usize = 0,
    seed: u64 = 0x50a4_2026,
    full: bool = false,
};

const SoakCycleRecord = struct {
    record_type: []const u8 = "soak_cycle",
    revision: []const u8,
    zig_version: []const u8 = builtin.zig_version_string,
    mode: []const u8,
    scheduler: []const u8,
    cycle: usize,
    elapsed_ms: f64,
    json_successes: u64,
    json_errors: u64,
    idle_reused: u64,
    idle_errors: u64,
    slow_reader_ok: u64,
    slow_reader_errors: u64,
    upgrade_ok: u64,
    upgrade_errors: u64,
    burst_total: u64,
    burst_200: u64,
    burst_rejected: u64,
    burst_unexpected_errors: u64,
    recovery_ok: u64,
    recovery_errors: u64,
    server_active_connections: i64,
    server_rejected_total: i64,
    server_reused_total: i64,
    rss_kib: u64,
    peak_rss_kib: u64,
    threads: usize,
    fds: usize,
    initial_fds: usize,
    time_wait: usize,
    ok: bool,
};

const SoakSummaryRecord = struct {
    record_type: []const u8 = "soak_summary",
    revision: []const u8,
    zig_version: []const u8 = builtin.zig_version_string,
    mode: []const u8,
    scheduler: []const u8,
    cycles_completed: usize,
    failed_cycles: usize,
    total_elapsed_s: f64,
    total_json_successes: u64,
    total_burst_rejected: u64,
    total_unexpected_errors: u64,
    initial_fds: usize,
    final_fds: usize,
    max_fds_after_drain: usize,
    warmup_rss_kib: u64,
    final_rss_kib: u64,
    peak_rss_kib: u64,
    warmup_threads: usize,
    final_threads: usize,
    idle_check_s: u64,
    idle_cpu_us: u64,
    idle_cpu_pct: f64,
    fd_leak_detected: bool,
    rss_growth_detected: bool,
    idle_spin_detected: bool,
    ok: bool,
};

const JsonWorker = struct {
    io: Io,
    gpa: Allocator,
    port: u16,
    ready: *std.atomic.Value(usize),
    stop: *std.atomic.Value(bool),
    successes: u64 = 0,
    errors: u64 = 0,

    fn run(self: *JsonWorker) void {
        const rbuf = self.gpa.alloc(u8, 8192) catch {
            self.errors += 1;
            _ = self.ready.fetchAdd(1, .release);
            return;
        };
        defer self.gpa.free(rbuf);

        var conn = common.HttpConn.connect(self.io, self.port, rbuf) catch {
            self.errors += 1;
            _ = self.ready.fetchAdd(1, .release);
            return;
        };
        defer conn.close();

        // Warm first request before signaling ready so keep-alive slot is already admitted.
        const first = conn.sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 4000, null, 0);
        if (first.ok) {
            self.successes += 1;
        } else {
            self.errors += 1;
        }
        _ = self.ready.fetchAdd(1, .release);

        while (!self.stop.load(.acquire)) {
            const res = conn.sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, true, 4000, null, 0);
            if (res.ok) {
                self.successes += 1;
            } else {
                self.errors += 1;
                break;
            }
            self.io.sleep(.fromMilliseconds(2), .awake) catch {};
        }
    }
};

const SlowReaderWorker = struct {
    io: Io,
    gpa: Allocator,
    port: u16,
    ready: *std.atomic.Value(usize),
    ok: u64 = 0,
    errors: u64 = 0,

    fn run(self: *SlowReaderWorker) void {
        const rbuf = self.gpa.alloc(u8, 64 * 1024) catch {
            self.errors += 1;
            _ = self.ready.fetchAdd(1, .release);
            return;
        };
        defer self.gpa.free(rbuf);

        var conn = common.HttpConn.connect(self.io, self.port, rbuf) catch {
            self.errors += 1;
            _ = self.ready.fetchAdd(1, .release);
            return;
        };
        defer conn.close();
        _ = self.ready.fetchAdd(1, .release);

        const res = conn.sendAndReceive(
            req_download_close,
            null,
            .{ .repeat_byte = .{ .byte = 'x', .len = 1024 * 1024 } },
            false,
            5000,
            null,
            2,
        );
        if (res.ok) {
            self.ok += 1;
        } else {
            self.errors += 1;
        }
    }
};

const UpgradeWorker = struct {
    io: Io,
    gpa: Allocator,
    port: u16,
    ready: *std.atomic.Value(usize),
    pings: usize,
    delay_ms: u32,
    ok: u64 = 0,
    errors: u64 = 0,

    fn run(self: *UpgradeWorker) void {
        const rbuf = self.gpa.alloc(u8, 4096) catch {
            self.errors += 1;
            _ = self.ready.fetchAdd(1, .release);
            return;
        };
        defer self.gpa.free(rbuf);

        var conn = common.HttpConn.connect(self.io, self.port, rbuf) catch {
            self.errors += 1;
            _ = self.ready.fetchAdd(1, .release);
            return;
        };
        defer conn.close();
        _ = self.ready.fetchAdd(1, .release);

        conn.upgradeAndEcho(self.pings, self.delay_ms, 4000) catch {
            self.errors += 1;
            return;
        };
        self.ok += 1;
    }
};

const BurstWorker = struct {
    io: Io,
    gpa: Allocator,
    port: u16,
    hold_ms: u32,
    got_200: u64 = 0,
    got_rejected: u64 = 0,
    unexpected_err: u64 = 0,

    fn run(self: *BurstWorker) void {
        const rbuf = self.gpa.alloc(u8, 4096) catch {
            self.unexpected_err += 1;
            return;
        };
        defer self.gpa.free(rbuf);

        var conn = common.HttpConn.connect(self.io, self.port, rbuf) catch {
            // Connection refused / reset under overload is a bounded rejection.
            self.got_rejected += 1;
            return;
        };
        defer conn.close();

        // Send headers first; if admitted, hold briefly so simultaneous burst fills max_connections.
        var cap_buf: [256]u8 = undefined;
        const res = conn.sendAndReceive(req_healthz_ka, null, .{ .any_capture = &cap_buf }, false, 3000, null, 0);
        if (res.ok and std.mem.eql(u8, cap_buf[0..res.captured_len], "{\"status\":\"ok\"}")) {
            self.got_200 += 1;
            if (self.hold_ms > 0) self.io.sleep(.fromMilliseconds(self.hold_ms), .awake) catch {};
        } else if (res.status_code == 503) {
            self.got_rejected += 1;
        } else if (res.fail_stage == .read_head or res.fail_stage == .write or res.fail_stage == .reuse) {
            // Immediate close under overload (.close policy or concurrent accept saturation).
            self.got_rejected += 1;
        } else {
            // Timeout or corrupted 200 payload is an unexpected failure!
            self.unexpected_err += 1;
        }
    }
};

const DrainMetrics = struct {
    // Preserve -1 in the NDJSON when a counter could not be measured.
    active: i64 = -1,
    rejected: i64 = -1,
    reused: i64 = -1,

    fn counter(object: std.json.ObjectMap, key: []const u8) i64 {
        const value = object.get(key) orelse return -1;
        return switch (value) {
            .integer => |n| if (n >= 0) n else -1,
            else => -1,
        };
    }

    fn parse(gpa: Allocator, body: []const u8) DrainMetrics {
        const parsed = std.json.parseFromSlice(std.json.Value, gpa, body, .{}) catch return .{};
        defer parsed.deinit();
        if (parsed.value != .object) return .{};
        const object = parsed.value.object;
        const active = counter(object, "active_connections");
        return .{
            // The fixture may include the current /metrics connection.
            .active = if (active > 0) active - 1 else active,
            .rejected = counter(object, "connections_rejected_total"),
            .reused = counter(object, "keep_alive_reused_requests_total"),
        };
    }
};

test "drain metrics require a valid nonnegative integer gauge" {
    const t = std.testing;
    for ([_][]const u8{
        "",
        "{}",
        "[]",
        "{\"active_connections\":-1}",
        "{\"active_connections\":null}",
        "{\"active_connections\":\"1\"}",
        "{\"active_connections\":1.1}",
        "{\"active_connections\":1oops}",
        "{\"other\":{\"active_connections\":1}}",
        "{\"active_connections\":1,\"active_connections\":2}",
    }) |body| try t.expectEqual(-1, DrainMetrics.parse(t.allocator, body).active);

    try t.expectEqual(0, DrainMetrics.parse(t.allocator, "{\"active_connections\":0}").active);
    try t.expectEqual(0, DrainMetrics.parse(t.allocator, "{\"active_connections\" : 1}").active);
    try t.expectEqual(1, DrainMetrics.parse(t.allocator, "{\"active_connections\":2}").active);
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

    var cfg = SoakConfig{};
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--server-bin")) {
            cfg.server_bin = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--mode")) {
            cfg.mode = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--scheduler")) {
            cfg.scheduler = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--max-conn")) {
            cfg.max_conn = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--workers")) {
            cfg.workers = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--idle-ms")) {
            cfg.idle_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--header-ms")) {
            cfg.header_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--body-ms")) {
            cfg.body_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--write-ms")) {
            cfg.write_ms = try std.fmt.parseInt(u32, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--overload")) {
            cfg.overload = try nextArg(&args, arg);
        } else if (std.mem.eql(u8, arg, "--cycles")) {
            cfg.cycles = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
            cfg.cycles_set = true;
        } else if (std.mem.eql(u8, arg, "--duration-s")) {
            cfg.duration_s = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
            cfg.duration_set = true;
        } else if (std.mem.eql(u8, arg, "--idle-check-s")) {
            cfg.idle_check_s = try std.fmt.parseInt(u64, try nextArg(&args, arg), 10);
            cfg.idle_check_set = true;
        } else if (std.mem.eql(u8, arg, "--fd-tolerance")) {
            cfg.fd_tolerance = try std.fmt.parseInt(usize, try nextArg(&args, arg), 10);
        } else if (std.mem.eql(u8, arg, "--seed")) {
            cfg.seed = try std.fmt.parseInt(u64, try nextArg(&args, arg), 0);
        } else if (std.mem.eql(u8, arg, "--full")) {
            cfg.full = true;
        } else {
            common.logStderr(io, "unknown flag: {s}\n", .{arg});
            return error.InvalidArgument;
        }
    }

    if (cfg.full) {
        if (!cfg.cycles_set) cfg.cycles = 100;
        if (!cfg.duration_set) cfg.duration_s = 1800;
        if (!cfg.idle_check_set) cfg.idle_check_s = 60;
    }

    if (cfg.cycles == 0 or cfg.duration_s == 0 or cfg.duration_s > std.math.maxInt(u64) / 1000 or
        cfg.idle_check_s > std.math.maxInt(i64)) return error.InvalidArgument;
    const server_bin = cfg.server_bin orelse {
        common.logStderr(io, "error: --server-bin is required\n", .{});
        return error.MissingServerBin;
    };

    const rev = common.detectGitRevision(io, gpa);
    defer gpa.free(rev);
    var ndjson = common.NdjsonStdout{ .io = io };

    var mc_buf: [16]u8 = undefined;
    var idle_buf: [16]u8 = undefined;
    var hdr_buf: [16]u8 = undefined;
    var body_buf: [16]u8 = undefined;
    var wr_buf: [16]u8 = undefined;
    var wk_buf: [16]u8 = undefined;

    var argv: std.ArrayList([]const u8) = .empty;
    defer argv.deinit(gpa);
    try argv.appendSlice(gpa, &.{
        server_bin,
        "--port",
        "0",
        "--mode",
        cfg.mode,
        "--scheduler",
        cfg.scheduler,
        "--max-conn",
        std.fmt.bufPrint(&mc_buf, "{d}", .{cfg.max_conn}) catch unreachable,
        "--idle-ms",
        std.fmt.bufPrint(&idle_buf, "{d}", .{cfg.idle_ms}) catch unreachable,
        "--header-ms",
        std.fmt.bufPrint(&hdr_buf, "{d}", .{cfg.header_ms}) catch unreachable,
        "--body-ms",
        std.fmt.bufPrint(&body_buf, "{d}", .{cfg.body_ms}) catch unreachable,
        "--write-ms",
        std.fmt.bufPrint(&wr_buf, "{d}", .{cfg.write_ms}) catch unreachable,
        "--overload",
        cfg.overload,
        "--metrics",
        "1",
    });
    if (cfg.workers > 0) {
        try argv.append(gpa, "--workers");
        try argv.append(gpa, std.fmt.bufPrint(&wk_buf, "{d}", .{cfg.workers}) catch unreachable);
    }

    var srv = try common.ManagedServer.spawn(io, gpa, argv.items, null, false);
    defer srv.stop(io);

    const initial_fds = srv.initial_stat.fds;
    common.logStderr(io, "soak-driver rev={s} mode={s} scheduler={s} max_conn={d} cycles={d} duration_s={d} initial_fds={d} port={d}\n", .{
        rev, cfg.mode, cfg.scheduler, cfg.max_conn, cfg.cycles, cfg.duration_s, initial_fds, srv.port,
    });

    const soak_start = Io.Timestamp.now(io, .awake);
    const per_cycle_budget_ms: u64 = if (cfg.cycles > 0) (cfg.duration_s * 1000) / cfg.cycles else 1000;
    const active_ms: u64 = @max(@as(u64, 250), per_cycle_budget_ms -| 400);

    var total_json_ok: u64 = 0;
    var total_burst_rej: u64 = 0;
    var total_unexpected_errs: u64 = 0;
    var max_fds_after_drain: usize = initial_fds;
    var warmup_rss_kib: u64 = 0;
    var warmup_threads: usize = 0;
    var peak_rss_kib: u64 = srv.initial_stat.peak_rss_kib;
    var fd_leak_detected = false;
    var cycles_done: usize = 0;
    var failed_cycles: usize = 0;

    const json_worker_count: usize = 4;
    const slow_worker_count: usize = 2;
    const upgrade_worker_count: usize = 2;
    const idle_socket_count: usize = @min(@as(usize, 16), @max(@as(usize, 4), cfg.max_conn / 4));
    const burst_count: usize = cfg.max_conn + 16;

    for (0..cfg.cycles) |cycle| {
        const c_start = Io.Timestamp.now(io, .awake);

        // 1. Open idle keep-alive sockets first (stay well below max_conn).
        var idle_conns = try gpa.alloc(common.HttpConn, idle_socket_count);
        defer gpa.free(idle_conns);
        var idle_bufs = try gpa.alloc([2048]u8, idle_socket_count);
        defer gpa.free(idle_bufs);
        var idle_opened: usize = 0;
        var idle_errors: u64 = 0;
        var idle_reused: u64 = 0;

        for (0..idle_socket_count) |i| {
            idle_conns[i] = common.HttpConn.connect(io, srv.port, &idle_bufs[i]) catch {
                idle_errors += 1;
                break;
            };
            idle_opened += 1;
            const r = idle_conns[i].sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 3000, null, 0);
            if (!r.ok) idle_errors += 1;
        }

        // 2. Launch continuous JSON workers, slow readers, and /upgrade sessions.
        var ready_count = std.atomic.Value(usize).init(0);
        var stop_flag = std.atomic.Value(bool).init(false);
        var json_workers: [json_worker_count]JsonWorker = undefined;
        var slow_workers: [slow_worker_count]SlowReaderWorker = undefined;
        var upg_workers: [upgrade_worker_count]UpgradeWorker = undefined;

        var steady_group: Io.Group = .init;
        for (&json_workers) |*w| {
            w.* = .{ .io = io, .gpa = gpa, .port = srv.port, .ready = &ready_count, .stop = &stop_flag };
            try steady_group.concurrent(io, JsonWorker.run, .{w});
        }
        for (&slow_workers) |*w| {
            w.* = .{ .io = io, .gpa = gpa, .port = srv.port, .ready = &ready_count };
            try steady_group.concurrent(io, SlowReaderWorker.run, .{w});
        }
        const upg_pings: usize = 4;
        const upg_delay: u32 = @intCast(@min(@as(u64, 80), active_ms / (upg_pings + 1)));
        for (&upg_workers) |*w| {
            w.* = .{ .io = io, .gpa = gpa, .port = srv.port, .ready = &ready_count, .pings = upg_pings, .delay_ms = upg_delay };
            try steady_group.concurrent(io, UpgradeWorker.run, .{w});
        }

        // Wait until steady workers have acquired their admitted sockets before launching overload burst.
        const expected_ready = json_worker_count + slow_worker_count + upgrade_worker_count;
        const wait_start = Io.Timestamp.now(io, .awake);
        while (ready_count.load(.acquire) < expected_ready and wait_start.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds() < 3000) {
            io.sleep(.fromMilliseconds(5), .awake) catch {};
        }

        // 3. Launch overload burst exceeding max_connections!
        const burst_workers = try gpa.alloc(BurstWorker, burst_count);
        defer gpa.free(burst_workers);
        var burst_group: Io.Group = .init;
        const burst_hold: u32 = @intCast(@min(@as(u64, 150), active_ms / 2));
        for (burst_workers) |*bw| {
            bw.* = .{ .io = io, .gpa = gpa, .port = srv.port, .hold_ms = burst_hold };
            try burst_group.concurrent(io, BurstWorker.run, .{bw});
        }
        burst_group.await(io) catch {};

        // Let steady traffic continue for the remainder of active_ms.
        const spent_ms = c_start.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds();
        if (spent_ms < @as(i64, @intCast(active_ms))) {
            io.sleep(.fromMilliseconds(@intCast(@as(i64, @intCast(active_ms)) - spent_ms)), .awake) catch {};
        }

        // Reuse idle sockets if within idle_ms, then close them.
        const now_ns = Io.Timestamp.now(io, .awake).nanoseconds;
        for (idle_conns[0..idle_opened]) |*c| {
            const gap_ms = @divTrunc(now_ns - c.last_done_ns, 1_000_000);
            if (gap_ms + 150 < @as(i96, cfg.idle_ms)) {
                const r = c.sendAndReceive(req_healthz_ka, null, .{ .exact = "{\"status\":\"ok\"}" }, true, 3000, null, 0);
                if (r.ok) {
                    idle_reused += 1;
                } else {
                    idle_errors += 1;
                }
            }
            c.close();
        }

        // Stop steady workers and join all active cycle traffic.
        stop_flag.store(true, .release);
        steady_group.await(io) catch {};

        // 4. Drain & verify recovery + FD return + server metrics.
        var recovery_ok: u64 = 0;
        var recovery_errs: u64 = 0;
        var rbuf: [4096]u8 = undefined;
        for (0..4) |_| {
            var hc = common.HttpConn.connect(io, srv.port, &rbuf) catch {
                recovery_errs += 1;
                continue;
            };
            defer hc.close();
            const r = hc.sendAndReceive(req_healthz_close, null, .{ .exact = "{\"status\":\"ok\"}" }, false, 3000, null, 0);
            if (r.ok) recovery_ok += 1 else recovery_errs += 1;
        }

        // Wait for server FDs to settle back to initial_fds before querying /metrics (so active_connections == 0).
        const drain_deadline_ms: i64 = @as(i64, cfg.idle_ms) + 1500;
        const drain_start = Io.Timestamp.now(io, .awake);
        var stat = common.readProcStat(io, gpa, srv.pid);
        while (stat.fds > initial_fds + cfg.fd_tolerance and drain_start.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds() < drain_deadline_ms) {
            io.sleep(.fromMilliseconds(25), .awake) catch {};
            stat = common.readProcStat(io, gpa, srv.pid);
        }

        // Query /metrics (expecting active_connections == 1 during the /metrics request itself, or 0 after).
        var metrics: DrainMetrics = .{};
        if (common.HttpConn.connect(io, srv.port, &rbuf)) |mc_val| {
            var mc = mc_val;
            defer mc.close();
            var m_buf: [2048]u8 = undefined;
            const mr = mc.sendAndReceive(req_metrics_close, null, .{ .any_capture = &m_buf }, false, 3000, null, 0);
            if (mr.ok and mr.bytes == mr.captured_len) metrics = DrainMetrics.parse(gpa, m_buf[0..mr.captured_len]);
        } else |_| {}

        // Wait briefly for the /metrics connection itself to close and re-sample FDs/RSS/threads.
        const post_m_start = Io.Timestamp.now(io, .awake);
        stat = common.readProcStat(io, gpa, srv.pid);
        while (stat.fds > initial_fds + cfg.fd_tolerance and post_m_start.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds() < 1000) {
            io.sleep(.fromMilliseconds(20), .awake) catch {};
            stat = common.readProcStat(io, gpa, srv.pid);
        }

        var json_ok: u64 = 0;
        var json_err: u64 = 0;
        for (json_workers) |w| {
            json_ok += w.successes;
            json_err += w.errors;
        }
        var slow_ok: u64 = 0;
        var slow_err: u64 = 0;
        for (slow_workers) |w| {
            slow_ok += w.ok;
            slow_err += w.errors;
        }
        var upg_ok: u64 = 0;
        var upg_err: u64 = 0;
        for (upg_workers) |w| {
            upg_ok += w.ok;
            upg_err += w.errors;
        }
        var b_200: u64 = 0;
        var b_rej: u64 = 0;
        var b_unexp: u64 = 0;
        for (burst_workers) |bw| {
            b_200 += bw.got_200;
            b_rej += bw.got_rejected;
            b_unexp += bw.unexpected_err;
        }

        const fd_ok = stat.alive and stat.fds <= initial_fds + cfg.fd_tolerance;
        if (!fd_ok) fd_leak_detected = true;
        if (stat.fds > max_fds_after_drain) max_fds_after_drain = stat.fds;
        if (stat.peak_rss_kib > peak_rss_kib) peak_rss_kib = stat.peak_rss_kib;
        if (cycle == 1 or (cfg.cycles == 1 and cycle == 0)) {
            warmup_rss_kib = stat.rss_kib;
            warmup_threads = stat.threads;
        }

        const cycle_unexp = json_err + idle_errors + slow_err + upg_err + b_unexp + recovery_errs;
        total_json_ok += json_ok;
        total_burst_rej += b_rej;
        total_unexpected_errs += cycle_unexp;

        const cycle_ok = fd_ok and metrics.active == 0 and cycle_unexp == 0 and recovery_ok == 4 and upg_ok == upgrade_worker_count;
        if (!cycle_ok) failed_cycles += 1;
        const c_elapsed_ms = @as(f64, @floatFromInt(@max(@as(i96, 1), c_start.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds()))) / 1_000_000.0;

        ndjson.emit(gpa, SoakCycleRecord{
            .revision = rev,
            .mode = cfg.mode,
            .scheduler = cfg.scheduler,
            .cycle = cycle,
            .elapsed_ms = c_elapsed_ms,
            .json_successes = json_ok,
            .json_errors = json_err,
            .idle_reused = idle_reused,
            .idle_errors = idle_errors,
            .slow_reader_ok = slow_ok,
            .slow_reader_errors = slow_err,
            .upgrade_ok = upg_ok,
            .upgrade_errors = upg_err,
            .burst_total = burst_count,
            .burst_200 = b_200,
            .burst_rejected = b_rej,
            .burst_unexpected_errors = b_unexp,
            .recovery_ok = recovery_ok,
            .recovery_errors = recovery_errs,
            .server_active_connections = metrics.active,
            .server_rejected_total = metrics.rejected,
            .server_reused_total = metrics.reused,
            .rss_kib = stat.rss_kib,
            .peak_rss_kib = stat.peak_rss_kib,
            .threads = stat.threads,
            .fds = stat.fds,
            .initial_fds = initial_fds,
            .time_wait = common.countTimeWait(io, gpa),
            .ok = cycle_ok,
        });

        common.logStderr(io, "cycle {d}/{d}: json={d} upg={d}/{d} burst_rej={d} recov={d}/4 fds={d}/{d} rss={d}KiB thr={d} active={d} {s}\n", .{
            cycle + 1, cfg.cycles, json_ok, upg_ok, upgrade_worker_count, b_rej, recovery_ok, stat.fds, initial_fds, stat.rss_kib, stat.threads, metrics.active, if (cycle_ok) "OK" else "FAIL",
        });

        cycles_done += 1;
        const total_so_far_s = soak_start.durationTo(Io.Timestamp.now(io, .awake)).toSeconds();
        if (cfg.duration_set and !cfg.cycles_set and total_so_far_s >= @as(i64, @intCast(cfg.duration_s))) break;
    }

    // 5. Final idle CPU check (< 1% of one core).
    const idle_before = common.readProcStat(io, gpa, srv.pid);
    io.sleep(.fromSeconds(@intCast(cfg.idle_check_s)), .awake) catch {};
    const idle_after = common.readProcStat(io, gpa, srv.pid);
    const idle_cpu_us = idle_after.cpu_us -| idle_before.cpu_us;
    const idle_window_us = @max(@as(f64, 1.0), @as(f64, @floatFromInt(cfg.idle_check_s)) * 1_000_000.0);
    const idle_cpu_pct = (@as(f64, @floatFromInt(idle_cpu_us)) / idle_window_us) * 100.0;
    const idle_spin_detected = idle_cpu_pct >= 1.0;

    if (warmup_rss_kib == 0) warmup_rss_kib = idle_after.rss_kib;
    if (warmup_threads == 0) warmup_threads = idle_after.threads;
    // Flag unbounded RSS leak if post-warmup RSS grew by >50% AND >16 MiB.
    const rss_growth_detected = (cycles_done >= 3) and
        (idle_after.rss_kib > warmup_rss_kib + 16 * 1024) and
        (idle_after.rss_kib * 2 > warmup_rss_kib * 3);

    const total_elapsed_s = @as(f64, @floatFromInt(@max(@as(i96, 1), soak_start.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds()))) / 1_000_000_000.0;
    const all_ok = cycles_done > 0 and failed_cycles == 0 and
        !fd_leak_detected and !rss_growth_detected and !idle_spin_detected and
        total_unexpected_errs == 0 and idle_after.alive and idle_after.fds <= initial_fds + cfg.fd_tolerance;

    ndjson.emit(gpa, SoakSummaryRecord{
        .revision = rev,
        .mode = cfg.mode,
        .scheduler = cfg.scheduler,
        .cycles_completed = cycles_done,
        .failed_cycles = failed_cycles,
        .total_elapsed_s = total_elapsed_s,
        .total_json_successes = total_json_ok,
        .total_burst_rejected = total_burst_rej,
        .total_unexpected_errors = total_unexpected_errs,
        .initial_fds = initial_fds,
        .final_fds = idle_after.fds,
        .max_fds_after_drain = max_fds_after_drain,
        .warmup_rss_kib = warmup_rss_kib,
        .final_rss_kib = idle_after.rss_kib,
        .peak_rss_kib = peak_rss_kib,
        .warmup_threads = warmup_threads,
        .final_threads = idle_after.threads,
        .idle_check_s = cfg.idle_check_s,
        .idle_cpu_us = idle_cpu_us,
        .idle_cpu_pct = idle_cpu_pct,
        .fd_leak_detected = fd_leak_detected,
        .rss_growth_detected = rss_growth_detected,
        .idle_spin_detected = idle_spin_detected,
        .ok = all_ok,
    });

    common.logStderr(io, "\nSOAK SUMMARY: cycles={d} failed_cycles={d} elapsed={d:.1}s fds={d}->{d} (max={d}) rss={d}->{d}KiB threads={d}->{d} idle_cpu={d:.3}% errors={d} -> {s}\n", .{
        cycles_done,
        failed_cycles,
        total_elapsed_s,
        initial_fds,
        idle_after.fds,
        max_fds_after_drain,
        warmup_rss_kib,
        idle_after.rss_kib,
        warmup_threads,
        idle_after.threads,
        idle_cpu_pct,
        total_unexpected_errs,
        if (all_ok) "PASS" else "FAIL",
    });

    if (ndjson.failed) return error.OutputFailed;
    if (!all_ok) return error.SoakFailed;
}

fn checkSoak(first_metrics: ?[]const u8, expected_active: []const i64) !void {
    const t = std.testing;
    const bins = @import("test_bins");
    var env = std.process.Environ.Map.init(t.allocator);
    defer env.deinit();
    if (first_metrics) |body| try env.put("TEST_FIRST_METRICS", body);
    var buf: [16]u8 = undefined;
    const count = try std.fmt.bufPrint(&buf, "{d}", .{expected_active.len});
    const result = try std.process.run(t.allocator, t.io, .{
        .argv = &.{
            bins.driver,
            "--server-bin",
            bins.fixture,
            "--scheduler",
            "epoll",
            "--max-conn",
            "24",
            "--cycles",
            count,
            "--duration-s",
            "1",
            "--idle-check-s",
            "1",
        },
        .environ_map = &env,
    });
    defer t.allocator.free(result.stdout);
    defer t.allocator.free(result.stderr);
    errdefer std.debug.print("{s}\n{s}\n", .{ result.stdout, result.stderr });

    var records = std.mem.tokenizeScalar(u8, result.stdout, '\n');
    var failed: usize = 0;
    for (expected_active, 0..) |active, i| {
        const cycle = try std.json.parseFromSlice(SoakCycleRecord, t.allocator, records.next() orelse return error.MissingCycle, .{});
        defer cycle.deinit();
        try t.expectEqualStrings("soak_cycle", cycle.value.record_type);
        try t.expectEqual(i, cycle.value.cycle);
        try t.expectEqual(active, cycle.value.server_active_connections);
        try t.expectEqual(active == 0, cycle.value.ok);
        if (active != 0) failed += 1;
    }
    const summary = try std.json.parseFromSlice(SoakSummaryRecord, t.allocator, records.next() orelse return error.MissingSummary, .{});
    defer summary.deinit();
    try t.expectEqualStrings("soak_summary", summary.value.record_type);
    try t.expectEqual(expected_active.len, summary.value.cycles_completed);
    try t.expectEqual(failed, summary.value.failed_cycles);
    try t.expectEqual(failed == 0, summary.value.ok);
    try t.expect(records.next() == null);
    try t.expect(result.term == .exited);
    try t.expectEqual(failed == 0, result.term.exited == 0);
}

test "soak rejects a residual connection" {
    try checkSoak("{\"active_connections\":2}", &.{1});
}

test "soak rejects missing metrics" {
    try checkSoak("{}", &.{-1});
}

test "one failed cycle followed by a healthy cycle still fails the soak" {
    try checkSoak("{\"active_connections\":2}", &.{ 1, 0 });
}

test "healthy soak exits successfully" {
    try checkSoak(null, &.{0});
}
