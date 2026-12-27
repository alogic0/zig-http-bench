//! Standalone HTTP workloads. No server source, remote shell or site-specific
//! routes are required. Only the caller-supplied local PID enables server stats.
const std = @import("std");
const builtin = @import("builtin");
const common = @import("common.zig");
const transport = @import("endpoint.zig");
const load = @import("worker.zig");
const input = @import("scenario.zig");
const host = @import("host.zig");
const order = @import("order.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const version = @import("version.zig").version;

const Destination = struct {
    label: Text,
    endpoint: transport.Endpoint,
    pid: ?i32,
};

pub fn buildHeaders(gpa: Allocator, target: transport.Endpoint, s: input.Scenario) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(gpa);
    try out.print(gpa, "{s} {s} HTTP/1.1\r\nHost: {s}\r\nConnection: {s}\r\n", .{
        s.method, s.path orelse target.target, target.host, if (s.keep_alive) "keep-alive" else "close",
    });
    for (s.headers) |header| {
        try out.appendSlice(gpa, header);
        try out.appendSlice(gpa, "\r\n");
    }
    if (s.body != null or std.mem.eql(u8, s.method, "POST") or std.mem.eql(u8, s.method, "PUT") or std.mem.eql(u8, s.method, "PATCH")) {
        try out.print(gpa, "Content-Length: {d}\r\n", .{if (s.body) |body| body.len else 0});
    }
    try out.appendSlice(gpa, "\r\n");
    return out.toOwnedSlice(gpa);
}

pub const Phase = struct {
    record_type: Text = "phase",
    revision: Text = version,
    zig_version: Text = builtin.zig_version_string,
    build: Text,
    workload: Text,
    phase: Text,
    method: Text,
    seed: u64,
    paired_run_id: usize,
    pairs_total: usize,
    paired: bool,
    scenario_count: usize,
    order_index: usize,
    clients: usize,
    keep_alive: bool,
    expect_status: u16,
    timeout_ms: u32,
    duration_ms: u64,
    request_bytes: usize,
    offered_rps: u64,
    scheduled_requests: usize,
    attempts: usize = 0,
    successes: u64 = 0,
    reused_requests: u64 = 0,
    errors_by_stage: common.ErrorsByStage = .{},
    bytes: u64 = 0,
    elapsed_ms: f64 = 0,
    rps: f64 = 0,
    latency_us: common.LatencySummary = .{},
    ttfb_p50_us: u64 = 0,
    ttfb_p99_us: u64 = 0,
    client_cpu_us: u64 = 0,
    server_cpu_us: ?u64 = null,
    server_cpu_ticks: ?common.CpuTicks = null,
    cpu_us_per_req: ?f64 = null,
    rss_kib: ?u64 = null,
    peak_rss_kib: ?u64 = null,
    threads: ?usize = null,
    fds: ?usize = null,
    client_cpus: ?Text = null,
    time_wait_limit: ?usize = null,
    saturation: host.Saturation = .{},
    time_wait_before: ?usize,
    time_wait: ?usize = null,
    ok: bool = false,
};

const Run = struct {
    io: Io,
    gpa: Allocator,
    cfg: *const input.Config,
    client_count: usize,
    tw_limit: ?usize,
    out: common.NdjsonStdout,

    fn phase(self: *Run, d: Destination, s: input.Scenario, headers: Text, id: usize, position: usize, warmup: bool) !Phase {
        const io = self.io;
        const gpa = self.gpa;
        const duration = if (warmup) s.warmup_ms else s.duration_ms;
        const requests: ?usize = if (warmup) null else s.requests;
        const scheduled = requests orelse if (s.rate > 0) try load.Offered.count(s.rate, duration) else 0;
        var p = Phase{
            .build = d.label,
            .workload = s.name,
            .phase = if (warmup) "warmup" else "measure",
            .method = s.method,
            .seed = self.cfg.seed,
            .paired_run_id = id,
            .pairs_total = self.cfg.pairs,
            .paired = self.cfg.baseline != null,
            .scenario_count = self.cfg.scenarios.len,
            .order_index = position,
            .clients = s.clients,
            .keep_alive = s.keep_alive,
            .expect_status = s.expect_status,
            .timeout_ms = s.timeout_ms,
            .duration_ms = duration,
            .request_bytes = headers.len + (if (s.body) |body| body.len else 0),
            .offered_rps = s.rate,
            .scheduled_requests = scheduled,
            .client_cpus = self.cfg.client_cpus,
            .time_wait_limit = self.tw_limit,
            .time_wait_before = try order.settle(io, self.cfg.max_time_wait, self.cfg.settle_timeout_ms),
        };
        const before = if (d.pid) |pid| common.readProcStat(io, gpa, pid) else common.ProcStat{};
        if (d.pid != null and !before.alive) return error.ServerProcessUnavailable;
        const n = if (scheduled == 0) s.clients else @min(s.clients, scheduled);
        const workers = try gpa.alloc(load.WorkerConfig, n);
        defer gpa.free(workers);
        var stop = std.atomic.Value(bool).init(false);
        var gate: Io.Event = .unset;
        var group: Io.Group = .init;
        // Bound reservoir storage across all clients in a phase. Histograms,
        // successes, bytes and errors are counted for every single request.
        for (workers, 0..) |*w, i| {
            const reservoir = common.LatencyRecorder{
                .max_stored_samples = @min(250_000, 1_000_000 / n),
                .rng = .init(self.cfg.seed +% i),
            };
            w.* = .{
                .io = io,
                .gpa = gpa,
                .port = d.endpoint.address.getPort(),
                .spec = .{ .name = s.name, .remote = d.endpoint, .req_headers = headers, .req_body = s.body, .is_head = std.mem.eql(u8, s.method, "HEAD"), .status = s.expect_status, .expected = if (s.expect_body) |body| .{ .exact = body } else .discard_any, .timeout_ms = s.timeout_ms, .keep_alive = s.keep_alive },
                .stop_flag = &stop,
                .start_gate = &gate,
                .start_ts = undefined,
                .fixed_requests = if (scheduled > 0) load.Offered.share(scheduled, n, i) else null,
                .offered_rate = s.rate,
                .worker_index = i,
                .total_workers = n,
                .lat = reservoir,
                .ttfb = reservoir,
            };
        }
        defer for (workers) |*w| {
            w.lat.deinit(gpa);
            w.ttfb.deinit(gpa);
        };
        for (workers) |*w| {
            group.concurrent(io, load.WorkerConfig.run, .{w}) catch |err| {
                // No partial load is valid. Release the gate without dialing.
                for (workers) |*other| other.fixed_requests = 0;
                gate.set(io);
                group.await(io) catch {};
                return err;
            };
        }
        const cpu = common.readSelfCpuUs();
        const started = Io.Timestamp.now(io, .awake);
        for (workers) |*w| w.start_ts = started;
        gate.set(io);
        if (duration != 0) {
            io.sleep(.fromMilliseconds(@intCast(duration)), .awake) catch |err| {
                stop.store(true, .release);
                group.cancel(io);
                return err;
            };
            stop.store(true, .release);
        }
        try group.await(io);
        // A count-limited paced workload also includes its last interarrival
        // interval so a short run cannot report more than the requested rate.
        if (requests != null and s.rate != 0) {
            const left = load.Offered.offset(s.rate, scheduled) - started.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds();
            if (left > 0) try io.sleep(.fromNanoseconds(left), .awake);
        }
        const ns = @max(1, started.durationTo(Io.Timestamp.now(io, .awake)).toNanoseconds());
        p.elapsed_ms = @as(f64, @floatFromInt(ns)) / 1e6;
        p.client_cpu_us = common.readSelfCpuUs() -| cpu;
        const after = if (d.pid) |pid| common.readProcStat(io, gpa, pid) else common.ProcStat{};
        p.time_wait = order.timeWait(io) catch null;
        var lat: common.LatencyAggregate = .{};
        var ttfb: common.LatencyAggregate = .{};
        defer lat.deinit(gpa);
        defer ttfb.deinit(gpa);
        var detail: Text = "";
        for (workers) |*w| {
            p.attempts += w.attempts;
            p.successes += w.successes;
            p.reused_requests += w.reused_requests;
            p.bytes += w.bytes;
            p.errors_by_stage.add(w.errors);
            lat.mergeFrom(gpa, &w.lat);
            ttfb.mergeFrom(gpa, &w.ttfb);
            if (detail.len == 0) detail = w.first_err_detail;
        }
        p.latency_us = lat.summarize();
        const first = ttfb.summarize();
        p.ttfb_p50_us = first.p50;
        p.ttfb_p99_us = first.p99;
        const done: f64 = @floatFromInt(p.successes);
        p.rps = done * 1000 / p.elapsed_ms;
        if (d.pid != null and after.alive) {
            p.server_cpu_us = after.cpu_us -| before.cpu_us;
            p.server_cpu_ticks = after.cpuTicksSince(before);
            if (p.successes > 0) p.cpu_us_per_req = @as(f64, @floatFromInt(p.server_cpu_us.?)) / done;
            p.rss_kib = after.rss_kib;
            p.peak_rss_kib = after.peak_rss_kib;
            p.threads = after.threads;
            p.fds = after.fds;
        }
        p.ok = p.successes > 0 and p.errors_by_stage.total() == 0 and (scheduled == 0 or scheduled == p.successes) and (d.pid == null or after.alive) and !lat.lost_samples and !ttfb.lost_samples;
        p.saturation = host.Saturation.detect(p, self.tw_limit, self.client_count, 0);
        if (!warmup and p.saturation.limited()) common.logStderr(io, "[warn] {s}/{s} generator CPU or TIME_WAIT near capacity\n", .{ d.label, s.name });
        try self.out.write(gpa, p);
        common.logStderr(io, "{s}  {s}  {s}  {d}/{d} successful  {d:.1} req/s  p99 {d} us  {s} {s}\n", .{ d.label, s.name, p.phase, p.successes, if (scheduled > 0) scheduled else p.attempts, p.rps, p.latency_us.p99, if (p.ok) "ok" else "FAILED", detail });
        return p;
    }
};

pub const Sample = struct {
    ok: bool,
    host_limited: bool = false,
    position: usize,
    rps: f64,
    p99: f64,
    ttfb: f64,
    cpu: ?f64,
    rss: ?f64,
    threads: ?f64,

    pub fn from(p: Phase) Sample {
        return .{ .ok = p.ok, .host_limited = p.saturation.limited(), .position = p.order_index, .rps = p.rps, .p99 = @floatFromInt(p.latency_us.p99), .ttfb = @floatFromInt(p.ttfb_p99_us), .cpu = p.cpu_us_per_req, .rss = if (p.rss_kib) |v| @floatFromInt(v) else null, .threads = if (p.threads) |v| @floatFromInt(v) else null };
    }
};

pub const Pair = [2]Sample;

pub const Summary = struct {
    collection: Text = "interleaved",
    record_type: Text = "summary",
    revision: Text = version,
    zig_version: Text = builtin.zig_version_string,
    workload: Text,
    phase: Text = "measure",
    baseline_build: Text = "baseline",
    candidate_build: Text = "candidate",
    pairs_total: usize,
    valid_pairs: usize = 0,
    baseline_failures: usize = 0,
    candidate_failures: usize = 0,
    seed: u64,
    rps: common.RatioStats = .{},
    p99_us: common.RatioStats = .{},
    ttfb_p99_us: common.RatioStats = .{},
    cpu_us_per_req: common.RatioStats = .{},
    rss_kib: common.RatioStats = .{},
    threads: common.RatioStats = .{},
    order_effect: order.Effect = .{},
    host_limited: bool = false,
    order_sensitive: bool = false,
    inconclusive: bool = false,
    notes: Text = "ok",
};

pub fn summarize(gpa: Allocator, pairs: []const Pair, name: Text, seed: u64) !Summary {
    var result = Summary{ .workload = name, .seed = seed, .pairs_total = pairs.len };
    var observed: std.ArrayList(order.Observation) = .empty;
    defer observed.deinit(gpa);
    for (pairs) |p| {
        if (p[0].host_limited or p[1].host_limited) result.host_limited = true;
        if (!p[0].ok) result.baseline_failures += 1;
        if (!p[1].ok) result.candidate_failures += 1;
        if (!p[0].ok or !p[1].ok) continue;
        result.valid_pairs += 1;
        try observed.append(gpa, .{ .baseline_first = p[0].position < p[1].position, .rps_ratio = p[1].rps / p[0].rps, .p99_ratio = if (p[0].p99 > 0) p[1].p99 / p[0].p99 else 0 });
    }
    result.order_effect = try order.inspect(gpa, observed.items);
    result.order_sensitive = result.order_effect.sensitive;
    const base = try gpa.alloc(f64, pairs.len);
    defer gpa.free(base);
    const cand = try gpa.alloc(f64, pairs.len);
    defer gpa.free(cand);
    inline for (.{ "rps", "p99", "ttfb", "cpu", "rss", "threads" }, .{ "rps", "p99_us", "ttfb_p99_us", "cpu_us_per_req", "rss_kib", "threads" }, 0..) |field, metric, i| {
        var count: usize = 0;
        for (pairs) |p| {
            if (!p[0].ok or !p[1].ok) continue;
            const a: ?f64 = @field(p[0], field);
            const b: ?f64 = @field(p[1], field);
            base[count] = a orelse continue;
            cand[count] = b orelse continue;
            count += 1;
        }
        const threshold: f64 = if (i == 0) 0.95 else if (i == 1 or i == 2) 1.10 else 1.0;
        @field(result, metric) = common.computePairedRatioStats(gpa, base[0..count], cand[0..count], threshold, seed ^ i);
    }
    result.inconclusive = result.valid_pairs != pairs.len or result.host_limited or result.order_sensitive or result.rps.inconclusive or result.p99_us.inconclusive;
    result.notes = if (result.valid_pairs != pairs.len) "failed_pairs" else if (result.host_limited) "host_limited" else if (result.order_sensitive) "order_sensitive" else if (result.valid_pairs < 2) "single_pair_ci_inconclusive" else if (result.inconclusive) "ci_straddles_target" else "ok";
    return result;
}

pub fn run(io: Io, gpa: Allocator, cfg: input.Config) !void {
    var storage = std.heap.ArenaAllocator.init(gpa);
    defer storage.deinit();
    const arena = storage.allocator();
    const placement = try host.Placement.init(cfg.client_cpus, null);
    defer placement.restore();
    var runner = Run{ .client_count = placement.client_count, .tw_limit = host.timeWaitLimit(io), .io = io, .gpa = gpa, .cfg = &cfg, .out = .{ .io = io } };
    const paired = cfg.baseline != null;
    const n: usize = if (paired) 2 else 1;
    var targets: [2]Destination = undefined;
    if (cfg.baseline) |url| targets[0] = .{ .label = "baseline", .endpoint = try transport.resolve(io, arena, url), .pid = cfg.baseline_pid };
    targets[n - 1] = .{ .label = "candidate", .endpoint = try transport.resolve(io, arena, cfg.url), .pid = cfg.pid };
    for (targets[0..n]) |d| if (d.pid) |pid| {
        if (!common.readProcStat(io, gpa, pid).alive) return error.ServerProcessUnavailable;
    };
    const pairs = try arena.alloc(Pair, cfg.pairs);
    var failed = false;
    var any_run = false;
    for (cfg.scenarios, 0..) |s, index| {
        const seed = cfg.seed +% index;
        const plan = try order.schedule(gpa, n, cfg.pairs, seed, cfg.order == .randomized);
        defer gpa.free(plan);
        var headers: [2][]u8 = undefined;
        headers[0] = try buildHeaders(gpa, targets[0].endpoint, s);
        defer gpa.free(headers[0]);
        if (paired) headers[1] = try buildHeaders(gpa, targets[1].endpoint, s);
        defer if (paired) gpa.free(headers[1]);
        for (plan, 0..) |positions, id| {
            for (positions[0..n], 0..) |slot, pos| {
                if (any_run and cfg.cooldown_ms > 0) try io.sleep(.fromMilliseconds(cfg.cooldown_ms), .awake);
                any_run = true;
                var healthy = true;
                if (s.warmup_ms > 0) healthy = (try runner.phase(targets[slot], s, headers[slot], id, pos, true)).ok;
                const p = try runner.phase(targets[slot], s, headers[slot], id, pos, false);
                pairs[id][slot] = Sample.from(p);
                pairs[id][slot].ok = p.ok and healthy;
                if (!pairs[id][slot].ok) failed = true;
            }
        }
        if (paired) {
            const summary = try summarize(gpa, pairs, s.name, seed);
            try runner.out.write(gpa, summary);
            if (summary.order_sensitive) common.logStderr(io, "{s} depends on target order. Repeat with isolated clients or more cooldown.\n", .{s.name});
        }
    }
    if (failed) return error.FailedRun;
}

test "request bytes preserve path queries, headers and binary lengths" {
    const t = std.testing;
    const bytes = try buildHeaders(t.allocator, .{ .address = .{ .ip4 = .loopback(80) }, .host = "example.test", .target = "/p?a=2" }, .{ .name = "sample", .method = "POST", .headers = &.{"X-Test: yes"}, .body = "a\x00b" });
    defer t.allocator.free(bytes);
    try t.expectEqualStrings("POST /p?a=2 HTTP/1.1\r\nHost: example.test\r\nConnection: keep-alive\r\nX-Test: yes\r\nContent-Length: 3\r\n\r\n", bytes);
}

test "invalid pairs never influence ratios and missing CPU stays unavailable" {
    const t = std.testing;
    const a = Sample{ .ok = true, .position = 0, .rps = 100, .p99 = 1, .ttfb = 1, .cpu = null, .rss = null, .threads = null };
    var b = a;
    b.position = 1;
    b.rps = 105;
    var bad = b;
    bad.rps = 5;
    bad.ok = false;
    const summary = try summarize(t.allocator, &.{ .{ a, b }, .{ a, bad } }, "test", 1234);
    try t.expectEqual(1, summary.valid_pairs);
    try t.expectEqual(1, summary.candidate_failures);
    try t.expectEqual(0, summary.cpu_us_per_req.pairs);
    try t.expectEqual(1.05, summary.rps.ratio_median);
    try t.expect(summary.inconclusive);
}
