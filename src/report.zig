//! Offline NDJSON reader shared by the HTML report and regression checks.
//! A failed or truncated run stays inspectable, even when it cannot pass a gate.
const std = @import("std");
const common = @import("common.zig");
const rollout = @import("rollout.zig");
const downloads = @import("download.zig");
const startup = @import("startup.zig");
const host = @import("host.zig");
const uploads = @import("upload.zig");
const Io = std.Io;
const Writer = Io.Writer;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const Ratio = common.RatioStats;
const Offered = @import("worker.zig").Offered;
const Percentiles = struct {
    p50: u64 = 0,
    p99: u64,
    count: u64 = 0,
};

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

const Limits = struct {
    rps: f64 = 0.95,
    p99: f64 = 1.10,
    cpu: ?f64 = null,
    rss: ?f64 = null,
    min_pairs: usize = 2,
    min_samples: u64 = 0,
    release_goals: bool = false,
    strict: bool = false,

    fn parse(args: []const Text) !Limits {
        var limits: Limits = .{};
        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            const name = args[i];
            if (eq(name, "--strict")) {
                limits.strict = true;
                continue;
            }
            if (eq(name, "--release-goals")) {
                limits.release_goals = true;
                continue;
            }
            i += 1;
            if (i == args.len) return error.InvalidArgument;
            if (eq(name, "--min-pairs") or eq(name, "--min-p99-samples")) {
                const n = std.fmt.parseUnsigned(usize, args[i], 10) catch return error.InvalidArgument;
                if (n == 0) return error.InvalidArgument;
                if (eq(name, "--min-pairs")) {
                    if (n < 2) return error.InvalidArgument;
                    limits.min_pairs = n;
                } else limits.min_samples = n;
                continue;
            }
            const value = std.fmt.parseFloat(f64, args[i]) catch return error.InvalidArgument;
            if (!std.math.isFinite(value) or value <= 0) return error.InvalidArgument;
            if (eq(name, "--min-rps-ratio")) {
                limits.rps = value;
            } else if (eq(name, "--max-p99-ratio")) {
                limits.p99 = value;
            } else if (eq(name, "--max-cpu-ratio")) {
                limits.cpu = value;
            } else if (eq(name, "--max-rss-ratio")) {
                limits.rss = value;
            } else return error.InvalidArgument;
        }
        return limits;
    }

    fn forSummary(self: Limits, s: Summary, clients: usize) Limits {
        var result = self;
        if (!self.release_goals or !eq(s.baseline_build, "httpz")) return result;
        const json = eq(s.workload, "active_json") or eq(s.workload, "json");
        const traffic = eq(s.workload, "traffic_70_20_5_5");
        if (clients == 8 and (json or traffic)) {
            result.rps = @max(self.rps, if (json) @as(f64, 1.50) else 1.60);
            result.cpu = @min(self.cpu orelse 1, if (json) @as(f64, 0.80) else 0.75);
        }
        if (clients >= 128) result.p99 = @min(self.p99, 1.05);
        return result;
    }
};

const Phase = struct {
    record_type: Text = "phase",
    build: Text,
    workload: Text,
    phase: Text,
    paired_run_id: usize,
    paired: ?bool = null,
    pairs_total: ?usize = null,
    scenario_count: ?usize = null,
    order_index: ?usize = null,
    successes: u64,
    rps: f64,
    latency_us: Percentiles,
    startup: ?startup.Metadata = null,
    reused_requests: u64 = 0,
    ok: bool,
    revision: Text = "",
    zig_version: Text = "",
    scheduler: Text = "",
    configured_workers: ?usize = null,
    mode: Text = "",
    metrics_enabled: bool = false,
    measurement_ms: ?u64 = null,
    idle_timeout_ms: ?u32 = null,
    connection_limit: ?usize = null,
    hot_wait_ms: ?u32 = null,
    idle_peers: usize = 0,
    idle_rounds: ?usize = null,
    idle_wait_ms: ?u32 = null,
    seed: ?u64 = null,
    clients: usize = 0,
    elapsed_ms: f64 = 0,
    offered_rps: u64 = 0,
    scheduled_requests: u64 = 0,
    capacity_rps: ?u64 = null,
    rate_sweep: ?Offered.Plan = null,
    missed_arrivals: ?u64 = null,
    schedule_delay_us: ?Percentiles = null,
    request_latency_us: ?Percentiles = null,
    cpu_us_per_req: ?f64 = null,
    server_cpu_ticks: ?common.CpuTicks = null,
    rss_kib: ?u64 = null,
    threads: ?usize = null,
    time_wait_before: ?usize = null,
    time_wait: ?usize = null,
    client_cpu_us: ?u64 = null,
    attempts: ?usize = null,
    errors_by_stage: common.ErrorsByStage = .{},
    streaming: bool = false,
    upload: ?uploads.Metadata = null,
    traffic: ?@import("worker.zig").Traffic = null,
    app: ?@import("worker.zig").App = null,
    download: ?downloads.Metadata = null,
    saturation: host.Saturation = .{},
    client_cpus: ?Text = null,
    server_cpus: ?Text = null,
    bytes: ?u64 = null,
    cpu_us_per_gib: ?f64 = null,

    fn errors(p: Phase) u64 {
        var count: u64 = 0;
        inline for (@typeInfo(common.ErrorsByStage).@"struct".field_names) |stage| count +|= @field(p.errors_by_stage, stage);
        return count;
    }

    fn isRate(p: *const Phase) bool {
        return p.paired == null and eq(p.workload, "rate_json") and !eq(p.phase, "warmup");
    }

    fn healthy(p: Phase) bool {
        if (p.isRate()) {
            const scheduled = Offered.count(p.offered_rps, p.measurement_ms orelse return false) catch return false;
            var buf: [32]u8 = undefined;
            const expected = std.fmt.bufPrint(&buf, "rps_{d}", .{p.offered_rps}) catch return false;
            if (!eq(expected, p.phase) or p.clients == 0 or p.capacity_rps == 0 or
                p.scheduled_requests != scheduled or p.attempts != scheduled or p.missed_arrivals != 0 or
                p.latency_us.count != scheduled or p.schedule_delay_us == null or p.request_latency_us == null or
                p.schedule_delay_us.?.count != scheduled or p.request_latency_us.?.count != scheduled) return false;
        }
        if (p.app) |counts| {
            if (!eq(p.workload, "app") or p.traffic != null or !counts.complete(p.successes)) return false;
        } else if (p.paired == null and eq(p.workload, "app")) return false;
        if (p.idle_rounds) |rounds| {
            if (!eq(p.workload, "idle_probe") or p.idle_peers == 0 or rounds == 0 or p.idle_wait_ms == null or
                @as(u128, rounds) * p.idle_peers != p.reused_requests or p.reused_requests != p.latency_us.count or
                p.successes < p.reused_requests or p.latency_us.count < 101) return false;
        }
        if (p.traffic) |counts| {
            if (!counts.complete(p.successes)) return false;
        } else if (p.paired == null and eq(p.workload, "traffic_70_20_5_5")) return false;
        if (!p.ok or p.errors() != 0) return false;
        if (p.startup) |meta| {
            if ((!eq(p.workload, startup.first) and !eq(p.workload, startup.followup)) or
                !eq(p.phase, "measure") or p.scheduled_requests != meta.samples or p.elapsed_ms <= 0 or
                !meta.valid(p)) return false;
        } else if (p.paired == null and (eq(p.workload, startup.first) or eq(p.workload, startup.followup))) return false;
        if (p.download) |meta| {
            if (p.upload != null or !meta.valid(p.workload, p.clients, p.successes, p.bytes)) return false;
        }
        if (p.upload) |meta| {
            if (meta.matched and (meta.corruption_rejected != true or !eq(meta.path, "/stream-upload"))) return false;
            if ((p.bytes orelse return false) != @as(u128, meta.body_bytes) * p.successes) return false;
            if (meta.duration_ms == 0) return false;
            for (uploads.cases) |case| {
                if (!eq(p.workload, case.name)) continue;
                if (case.size != meta.file_bytes or case.bodyLen() != meta.body_bytes) return false;
                break;
            } else return false;
            if ((meta.duration_ms == null) == (meta.requests_per_client == null)) return false;
            if (meta.requests_per_client) |n| {
                if (@as(u128, n) * p.clients != p.successes) return false;
            }
        }
        if (p.scheduled_requests > 0 and p.successes != p.scheduled_requests) return false;
        return snapshot(p.phase) or (p.successes != 0 and p.rps > 0);
    }
};

fn snapshot(phase: Text) bool {
    return eq(phase, "fresh") or eq(phase, "drained") or eq(phase, "unsupported");
}

const Summary = struct {
    record_type: Text = "summary",
    workload: Text,
    phase: Text,
    baseline_build: Text,
    candidate_build: Text,
    pairs_total: usize,
    valid_pairs: usize,
    baseline_failures: usize = 0,
    candidate_failures: usize = 0,
    rps: Ratio,
    p99_us: Ratio,
    request_p99_us: ?Ratio = null,
    cpu_us_per_req: ?Ratio = null,
    rss_kib: ?Ratio = null,
    notes: Text = "",
    order_sensitive: bool = false,
    matched_uploads: bool = false,
    matched_downloads: bool = false,
    host_limited: bool = false,
};

const Cycle = struct {
    cycle: usize,
    ok: bool,
    server_active_connections: i64,
    fds: usize,
    rss_kib: u64,
    threads: usize,
    json_successes: u64,
    burst_rejected: u64,
    recovery_ok: u64,
};

const Soak = struct {
    revision: Text = "",
    zig_version: Text = "",
    scheduler: Text = "",
    cycles_completed: usize,
    failed_cycles: usize = 0,
    total_elapsed_s: f64,
    total_unexpected_errors: u64,
    initial_fds: usize,
    final_fds: usize,
    idle_cpu_pct: f64,
    fd_leak_detected: bool = false,
    rss_growth_detected: bool = false,
    idle_spin_detected: bool = false,
    ok: bool,

    fn healthy(s: Soak) bool {
        return s.ok and s.failed_cycles == 0 and s.total_unexpected_errors == 0 and
            !s.fd_leak_detected and !s.rss_growth_detected and !s.idle_spin_detected;
    }
};

const Verdict = enum {
    pass,
    inconclusive,
    regression,
    incomplete,
    failed,
    unsupported,
    observed,

    fn label(v: Verdict) Text {
        return switch (v) {
            .pass => "Pass",
            .inconclusive => "Inconclusive",
            .regression => "Regression",
            .incomplete => "Incomplete",
            .failed => "Failed",
            .unsupported => "Unsupported",
            .observed => "Observed",
        };
    }
};

const Comparison = struct {
    data: Summary,
    verdict: Verdict = .observed,
    reason: Text = "",
    previous: ?Release = null,
    has_request_p99: bool = false,

    fn requestP99(row: *const Comparison, d: *const Data) ?Ratio {
        if (d.invalid_line != 0 or d.gap != null or !row.has_request_p99) return null;
        return row.data.request_p99_us;
    }
};

const Release = struct {
    revision: Text,
    rate: f64,
    p99: f64,
    cpu: ?f64,
    rss: ?f64,

    fn optionalMedian(m: ?Ratio, pairs: usize) ?f64 {
        const metric = m orelse return null;
        if (metric.pairs != pairs or metric.candidate_median <= 0) return null;
        return metric.candidate_median;
    }

    fn sample(a: Allocator, revision: Text, s: Summary) !Release {
        return .{
            .revision = try a.dupe(u8, revision),
            .rate = s.rps.candidate_median,
            .p99 = s.p99_us.candidate_median,
            .cpu = optionalMedian(s.cpu_us_per_req, s.pairs_total),
            .rss = optionalMedian(s.rss_kib, s.pairs_total),
        };
    }
};

// Keep only the latest comparable candidate for each timed fixture setup.
// A file's parse arena is discarded as soon as its rows have been rendered.
const Trends = std.StringHashMapUnmanaged(Release);

fn updateTrend(a: Allocator, scratch: Allocator, trends: *Trends, d: *const Data, row: *Comparison) !void {
    const s = row.data;
    if (d.failed_phases > 0 or s.valid_pairs < 2 or s.order_sensitive or s.host_limited or
        s.rps.candidate_median <= 0 or s.p99_us.candidate_median <= 0) return;
    switch (row.verdict) {
        .pass, .regression, .inconclusive => {},
        else => return,
    }
    var key_text: ?Text = null;
    var revision: ?Text = null;
    for (d.phases.items) |p| {
        if (!eq(p.workload, s.workload) or !eq(p.phase, s.phase)) continue;
        if (p.saturation.limited()) return;
        if (!eq(p.build, s.candidate_build)) continue;
        if (p.revision.len == 0 or eq(p.revision, "unknown") or (p.measurement_ms orelse 0) == 0 or
            p.download != null or p.upload != null or p.startup != null or p.clients == 0) return;
        const settings = try std.json.Stringify.valueAlloc(scratch, .{
            s.baseline_build,     s.candidate_build, p.workload,   p.phase,           p.mode,        p.scheduler,
            p.configured_workers, p.hot_wait_ms,     p.seed,       p.clients,         p.offered_rps, p.measurement_ms,
            p.connection_limit,   p.idle_timeout_ms, p.idle_peers, p.metrics_enabled, p.client_cpus, p.server_cpus,
            p.zig_version,
        }, .{});
        if (key_text) |k| if (!eq(k, settings) or !eq(revision.?, p.revision)) return;
        key_text = settings;
        revision = p.revision;
    }
    const k = key_text orelse return;
    const now = try Release.sample(a, revision.?, s);
    if (trends.getPtr(k)) |last| {
        if (!eq(last.revision, now.revision)) row.previous = last.*;
        last.* = now;
    } else try trends.put(a, try a.dupe(u8, k), now);
}

// Use the user's thresholds, not the producer's combined inconclusive flag.
// That flag also covers other thresholds and optional server CPU readings.
fn judge(metric: Ratio, threshold: f64, higher_better: bool) Verdict {
    if (metric.pairs < 2) return .inconclusive;
    if (higher_better) {
        if (metric.ci95_high < threshold) return .regression;
        if (metric.ci95_low >= threshold) return .pass;
    } else {
        if (metric.ci95_low > threshold) return .regression;
        if (metric.ci95_high <= threshold) return .pass;
    }
    return .inconclusive;
}

fn number(n: f64) bool {
    return std.math.isFinite(n) and n >= 0;
}

fn labelSafe(text: Text) bool {
    if (text.len == 0) return false;
    for (text) |ch| if (std.ascii.isControl(ch)) return false;
    return true;
}

fn validRatio(metric: Ratio) bool {
    if (!number(metric.baseline_median) or !number(metric.candidate_median) or !number(metric.ratio_median) or
        !number(metric.ci95_low) or !number(metric.ci95_high)) return false;
    if (metric.pairs == 0) return true;
    return (metric.baseline_median > 0 or metric.ci95_high > 0) and
        metric.ci95_low <= metric.ratio_median and metric.ratio_median <= metric.ci95_high;
}

const Transfer = struct {
    clients: usize,
    duration_ms: ?u64,
    requests_per_client: ?usize,

    fn from(p: Phase) ?Transfer {
        if (p.download) |m| return .{ .clients = p.clients, .duration_ms = m.duration_ms, .requests_per_client = m.requests_per_client };
        if (p.upload) |m| if (m.matched) return .{ .clients = p.clients, .duration_ms = m.duration_ms, .requests_per_client = m.requests_per_client };
        return null;
    }
};

const Series = struct {
    clients: usize = 0,
    min_samples: u64 = std.math.maxInt(u64),
    idle_rounds: ?usize = null,
    idle_wait_ms: ?u32 = null,
    measured_ms: ?u64 = null,
    missing_rss: bool = false,
    request_p99_valid: bool = true,
    transfer: ?Transfer = null,
    ids: std.AutoHashMapUnmanaged(usize, void) = .empty,
    failed: bool = false,
    covered: bool = false,
    duplicate: bool = false,
    highest: usize = 0,
    expected: ?usize = null,
    matched_uploads: bool = false,
    matched_downloads: bool = false,
    host_limited: bool = false,

    fn complete(s: Series, expected: usize) bool {
        return !s.duplicate and s.ids.count() == expected and s.highest < expected and
            (s.expected orelse expected) == expected;
    }
};

fn key(a: Allocator, build: Text, workload: Text, phase: Text) !Text {
    return std.fmt.allocPrint(a, "{d}/{s}{d}/{s}{s}", .{ build.len, build, workload.len, workload, phase });
}

const timing_stages = .{ "ready_queue", "worker_handoff", "handler", "socket_read", "socket_write" };
const TimingRecord = struct {
    build: Text,
    workload: Text,
    phase: Text,
    paired_run_id: usize,
    metrics: struct {
        ready_queue_count: ?u64 = null,
        ready_queue_total_ns: ?u64 = null,
        ready_queue_max_ns: ?u64 = null,
        worker_handoff_count: ?u64 = null,
        worker_handoff_total_ns: ?u64 = null,
        worker_handoff_max_ns: ?u64 = null,
        handler_count: ?u64 = null,
        handler_total_ns: ?u64 = null,
        handler_max_ns: ?u64 = null,
        socket_read_count: ?u64 = null,
        socket_read_total_ns: ?u64 = null,
        socket_read_max_ns: ?u64 = null,
        socket_write_count: ?u64 = null,
        socket_write_total_ns: ?u64 = null,
        socket_write_max_ns: ?u64 = null,
        ready_queue_log2_us: ?[32]u64 = null,
        handler_log2_us: ?[32]u64 = null,
    },

    fn valid(r: TimingRecord) bool {
        if (!labelSafe(r.build) or !labelSafe(r.workload) or !labelSafe(r.phase)) return false;
        inline for (timing_stages) |name| {
            const count = @field(r.metrics, name ++ "_count");
            const total = @field(r.metrics, name ++ "_total_ns");
            const max = @field(r.metrics, name ++ "_max_ns");
            if ((count == null) != (total == null) or (count == null) != (max == null)) return false;
        }
        return true;
    }
};

const Data = struct {
    probes: std.ArrayList(rollout.Sample) = .empty,
    rollout_summary: ?rollout.Summary = null,
    rates: std.ArrayList(RateRow) = .empty,
    timings: std.ArrayList(TimingRecord) = .empty,
    phases: std.ArrayList(Phase) = .empty,
    comparisons: std.ArrayList(Comparison) = .empty,
    cycles: std.ArrayList(Cycle) = .empty,
    soak: ?Soak = null,
    series: std.StringHashMapUnmanaged(Series) = .empty,
    builds: std.StringHashMapUnmanaged(bool) = .empty,
    invalid_line: usize = 0,
    gap: ?Text = null,
    failed_phases: usize = 0,
    failed_cycles: usize = 0,
    measured: usize = 0,
    requests: u64 = 0,
    max_rps: f64 = 0,
    max_p99: u64 = 0,
    passes: usize = 0,
    uncertain: usize = 0,
    regressions: usize = 0,
    failed_comparisons: usize = 0,
    startup_samples: ?usize = null,

    fn addPhase(d: *Data, a: Allocator, p: Phase) !void {
        if (!labelSafe(p.build) or !labelSafe(p.workload) or !labelSafe(p.phase) or !number(p.rps) or
            !number(p.elapsed_ms) or !number(p.cpu_us_per_req orelse 0) or !number(p.cpu_us_per_gib orelse 0)) return error.InvalidRecord;
        if (d.phases.items.len > 0) {
            const first = d.phases.items[0];
            if (!eq(first.client_cpus orelse "", p.client_cpus orelse "") or !eq(first.server_cpus orelse "", p.server_cpus orelse "")) return error.InvalidRecord;
            if (first.paired != p.paired or first.scenario_count != p.scenario_count or
                first.pairs_total != p.pairs_total) return error.InvalidRecord;
        }
        if (p.startup) |m| {
            if (d.startup_samples != null and d.startup_samples.? != m.samples)
                d.gap = "Inconsistent startup sample count";
            d.startup_samples = m.samples;
        }
        try d.phases.append(a, p);
        try d.builds.put(a, p.build, p.streaming);
        if (!p.healthy()) d.failed_phases += 1;
        if (eq(p.phase, "warmup")) return;
        const entry = try d.series.getOrPut(a, try key(a, p.build, p.workload, p.phase));
        const matched = p.upload != null and p.upload.?.matched;
        if (!entry.found_existing) entry.value_ptr.* = .{ .transfer = Transfer.from(p), .expected = p.pairs_total, .matched_uploads = matched, .matched_downloads = p.download != null };
        const s = entry.value_ptr;
        if (!entry.found_existing) {
            if (p.rate_sweep) |plan| s.expected = plan.pairs;
            s.clients = p.clients;
            s.idle_rounds = p.idle_rounds;
            s.idle_wait_ms = p.idle_wait_ms;
            s.measured_ms = p.measurement_ms;
        } else if (s.clients != p.clients or s.idle_rounds != p.idle_rounds or s.idle_wait_ms != p.idle_wait_ms or s.measured_ms != p.measurement_ms) {
            d.gap = "Inconsistent phase settings";
        }
        s.min_samples = @min(s.min_samples, p.latency_us.count);
        if (!p.isRate() or p.request_latency_us == null or p.request_latency_us.?.p99 == 0)
            s.request_p99_valid = false;
        if ((p.rss_kib orelse 0) == 0) s.missing_rss = true;
        if (!std.meta.eql(s.transfer, Transfer.from(p))) d.gap = "Inconsistent transfer settings";
        if (s.matched_downloads != (p.download != null)) d.gap = "Mixed download validation modes";
        s.host_limited = s.host_limited or p.saturation.limited();
        if (s.matched_uploads != matched) d.gap = "Mixed upload validation modes";
        if ((try s.ids.getOrPut(a, p.paired_run_id)).found_existing) s.duplicate = true;
        s.failed = s.failed or !p.healthy();
        s.highest = @max(s.highest, p.paired_run_id);
        if (!snapshot(p.phase)) {
            d.measured += 1;
            d.requests +|= p.successes;
        }
        d.max_rps = @max(d.max_rps, p.rps);
        d.max_p99 = @max(d.max_p99, p.latency_us.p99);
    }

    fn parseLine(d: *Data, a: Allocator, line: Text) !void {
        const opts = std.json.ParseOptions{ .ignore_unknown_fields = true };
        const header = try std.json.parseFromSliceLeaky(struct { record_type: Text }, a, line, opts);
        const kind = header.record_type;
        if (d.rollout_summary != null) return error.InvalidRecord;
        if (eq(kind, "rollout_sample")) {
            try d.probes.append(a, try std.json.parseFromSliceLeaky(rollout.Sample, a, line, opts));
        } else if (eq(kind, "rollout_summary")) {
            d.rollout_summary = try std.json.parseFromSliceLeaky(rollout.Summary, a, line, opts);
        } else if (eq(kind, "phase")) {
            try d.addPhase(a, try std.json.parseFromSliceLeaky(Phase, a, line, opts));
        } else if (eq(kind, "summary")) {
            const s = try std.json.parseFromSliceLeaky(Summary, a, line, opts);
            if (!labelSafe(s.workload) or !labelSafe(s.phase) or !labelSafe(s.baseline_build) or !labelSafe(s.candidate_build) or
                s.valid_pairs > s.pairs_total or !validRatio(s.rps) or !validRatio(s.p99_us) or
                !validRatio(s.request_p99_us orelse .{}) or
                !validRatio(s.cpu_us_per_req orelse .{}) or !validRatio(s.rss_kib orelse .{})) return error.InvalidRecord;
            try d.comparisons.append(a, .{ .data = s });
        } else if (eq(kind, "soak_cycle")) {
            const c = try std.json.parseFromSliceLeaky(Cycle, a, line, opts);
            if (c.cycle != d.cycles.items.len or d.soak != null) d.gap = "Missing or repeated soak cycle";
            if (!c.ok or c.server_active_connections != 0) d.failed_cycles += 1;
            try d.cycles.append(a, c);
        } else if (eq(kind, "soak_summary")) {
            if (d.soak != null) return error.InvalidRecord;
            const s = try std.json.parseFromSliceLeaky(Soak, a, line, opts);
            if (!number(s.total_elapsed_s) or !number(s.idle_cpu_pct)) return error.InvalidRecord;
            d.soak = s;
        } else if (eq(kind, "metrics")) {
            const rec = try std.json.parseFromSliceLeaky(TimingRecord, a, line, opts);
            if (!rec.valid()) return error.InvalidRecord;
            try d.timings.append(a, rec);
        } else return error.InvalidRecord;
    }

    fn compare(d: *Data, a: Allocator, row: *Comparison, settings: Limits) !Verdict {
        const s = row.data;
        const base = d.series.getPtr(try key(a, s.baseline_build, s.workload, s.phase));
        const cand = d.series.getPtr(try key(a, s.candidate_build, s.workload, s.phase));
        if (base) |b| {
            if (b.covered and b != cand) d.gap = "Duplicate comparison summary";
            b.covered = true;
        }
        if (cand) |c| c.covered = true;
        if (s.baseline_failures != 0 or s.candidate_failures != 0 or
            (base != null and base.?.failed) or (cand != null and cand.?.failed))
        {
            row.reason = "Failed phase";
            return .failed;
        }
        if (snapshot(s.phase) or eq(s.phase, "warmup")) return .observed;
        if ((base != null and base.?.matched_uploads != s.matched_uploads) or
            (cand != null and cand.?.matched_uploads != s.matched_uploads))
        {
            row.reason = "Mismatched upload validation";
            return .incomplete;
        }
        if ((base != null and base.?.matched_downloads != s.matched_downloads) or
            (cand != null and cand.?.matched_downloads != s.matched_downloads))
        {
            row.reason = "Mismatched download sources";
            return .incomplete;
        }
        // The fixture omits the larger streaming uploads for targets without
        // streaming support, but emits a summary for every workload key.
        const missing_legacy_upload = base == null and cand != null and s.valid_pairs == 0 and
            !(d.builds.get(s.baseline_build) orelse true) and
            (eq(s.workload, "stream_upload_1m") or eq(s.workload, "stream_upload_16m"));
        if (!s.matched_uploads and (eq(s.notes, "unsupported") or missing_legacy_upload)) return .unsupported;
        if (base == null or cand == null or s.valid_pairs != s.pairs_total or
            !base.?.complete(s.pairs_total) or !cand.?.complete(s.pairs_total) or
            s.rps.pairs != s.pairs_total or s.p99_us.pairs != s.pairs_total)
        {
            row.reason = "Missing or duplicate pairs";
            return .incomplete;
        }
        if (!std.meta.eql(base.?.transfer, cand.?.transfer)) {
            row.reason = "Mismatched transfer settings";
            return .incomplete;
        }
        if (eq(s.baseline_build, s.candidate_build)) return .observed;
        const limits = settings.forSummary(s, cand.?.clients);
        if (base.?.clients != cand.?.clients or base.?.idle_rounds != cand.?.idle_rounds or
            base.?.idle_wait_ms != cand.?.idle_wait_ms or base.?.measured_ms != cand.?.measured_ms)
        {
            row.reason = "Mismatched measurement settings";
            return .incomplete;
        }
        if (s.valid_pairs < limits.min_pairs) {
            row.reason = if (s.valid_pairs == 1) "Only one pair" else "Too few paired measurements";
            return .inconclusive;
        }
        const required = if (eq(s.workload, "idle_probe")) @max(101, limits.min_samples) else limits.min_samples;
        if (@min(base.?.min_samples, cand.?.min_samples) < required) {
            row.reason = "Too few p99 observations";
            return .inconclusive;
        }
        // A request-time interval is an optional diagnostic. The scheduled
        // latency interval remains the only p99 input to the gate.
        if (s.request_p99_us) |r| {
            row.has_request_p99 = r.pairs == s.pairs_total and r.ci95_low > 0 and
                r.baseline_median > 0 and r.candidate_median > 0 and
                base.?.request_p99_valid and cand.?.request_p99_valid and
                @min(base.?.min_samples, cand.?.min_samples) >= Offered.min_p99_samples;
        }
        if (s.host_limited or base.?.host_limited or cand.?.host_limited) {
            row.reason = "Generator CPU or TIME_WAIT near capacity";
            return .inconclusive;
        }
        if (s.order_sensitive) {
            row.reason = "Run order affects results";
            return .inconclusive;
        }
        const cpu = s.cpu_us_per_req orelse Ratio{};
        const rss = s.rss_kib orelse Ratio{};
        const rss_available = !base.?.missing_rss and !cand.?.missing_rss and rss.pairs == s.pairs_total and
            rss.baseline_median > 0 and rss.candidate_median > 0;
        const gates = [_]Verdict{
            judge(s.rps, limits.rps, true),
            judge(s.p99_us, limits.p99, false),
            if (limits.cpu) |cap| if (cpu.pairs == s.pairs_total) judge(cpu, cap, false) else .inconclusive else .pass,
            if (limits.rss) |cap| if (rss_available) judge(rss, cap, false) else .inconclusive else .pass,
        };
        const names = [_]Text{ "Throughput", "p99 latency", if (cpu.pairs == s.pairs_total) "CPU / request" else "CPU unavailable", if (rss_available) "RSS" else "RSS unavailable" };
        for (gates, names) |gate, name| {
            if (gate == .regression) {
                row.reason = name;
                return .regression;
            }
        }
        for (gates, names) |gate, name| {
            if (gate == .inconclusive) {
                row.reason = if (s.valid_pairs < 2) "Only one pair" else name;
                return .inconclusive;
            }
        }
        return .pass;
    }

    fn analyze(a: Allocator, input: Text, limits: Limits) !Data {
        var d: Data = .{};
        var lines = std.mem.splitScalar(u8, input, '\n');
        var number_line: usize = 0;
        while (lines.next()) |raw| {
            number_line += 1;
            const line = std.mem.trim(u8, raw, " \t\r");
            if (line.len == 0) continue;
            d.parseLine(a, line) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                if (d.invalid_line == 0) d.invalid_line = number_line;
            };
        }
        const other_run = d.phases.items.len != 0 or d.cycles.items.len != 0 or d.comparisons.items.len != 0 or d.soak != null;
        if (d.probes.items.len != 0 or d.rollout_summary != null) {
            if (other_run or d.timings.items.len != 0 or d.rollout_summary == null or
                !d.rollout_summary.?.consistent(d.probes.items))
            {
                d.gap = "Incomplete or inconsistent rollout";
            } else if (!d.rollout_summary.?.passed) d.regressions += 1;
            return d;
        }
        if (!other_run)
            return if (d.invalid_line > 0) error.InvalidRecord else error.EmptyInput;
        if (d.cycles.items.len > 0 or d.soak != null) {
            if (d.soak == null or d.cycles.items.len == 0 or d.soak.?.cycles_completed != d.cycles.items.len)
                d.gap = "Incomplete soak or missing final summary";
        }
        if ((d.phases.items.len > 0 or d.comparisons.items.len > 0) and d.measured == 0) d.gap = "No measured phases";
        if (d.phases.items.len > 0) {
            const first = d.phases.items[0];
            if (first.paired) |paired| {
                const targets: usize = if (paired) 2 else 1;
                if (d.builds.count() != targets) d.gap = "Missing or unexpected benchmark target";
            }
            if (first.scenario_count) |count| {
                if (d.series.count() != count *| d.builds.count()) d.gap = "Missing or repeated scenarios";
            }
        }
        if (d.startup_samples != null) {
            var builds = d.builds.keyIterator();
            while (builds.next()) |name| {
                const first = d.series.get(try key(a, name.*, startup.first, "measure"));
                const next = d.series.get(try key(a, name.*, startup.followup, "measure"));
                if (first == null or next == null or first.?.ids.count() != next.?.ids.count())
                    d.gap = "Missing startup or follow-up measurement";
            }
        }
        for (d.comparisons.items) |*row| {
            row.verdict = try d.compare(a, row, limits);
            switch (row.verdict) {
                .pass => d.passes += 1,
                .inconclusive => d.uncertain += 1,
                .regression => d.regressions += 1,
                .failed => d.failed_comparisons += 1,
                .incomplete => d.gap = "Missing or duplicate pairs",
                .observed, .unsupported => {},
            }
        }
        var it = d.series.valueIterator();
        while (it.next()) |s| {
            if (d.builds.count() > 1 and !s.covered) d.gap = "Missing comparison summaries";
            if (!s.complete(s.ids.count())) d.gap = "Missing or duplicate run IDs";
        }
        try collectRates(a, &d);
        return d;
    }

    fn verdict(d: *const Data) Verdict {
        if (d.invalid_line != 0 or d.gap != null) return .incomplete;
        if (d.failed_phases != 0 or d.failed_cycles != 0 or d.failed_comparisons != 0 or
            (d.soak != null and !d.soak.?.healthy())) return .failed;
        if (d.regressions != 0) return .regression;
        if (d.uncertain != 0) return .inconclusive;
        return .pass;
    }

    fn pairedRun(d: *const Data) bool {
        if (d.builds.count() > 1) return true;
        if (d.phases.items.len > 0 and (d.phases.items[0].paired orelse false)) return true;
        for (d.comparisons.items) |row| {
            if (!eq(row.data.baseline_build, row.data.candidate_build)) return true;
        }
        return false;
    }

    fn enforce(d: *const Data, strict: bool) !void {
        if (d.invalid_line != 0) return error.InvalidRecord;
        switch (d.verdict()) {
            .incomplete => return error.MissingPairs,
            .failed => return error.FailedRun,
            .regression => return error.Regression,
            .inconclusive => if (strict) return error.Inconclusive,
            else => {},
        }
    }
};

fn read(io: Io, a: Allocator, path: Text, limits: Limits) !Data {
    const input = try Io.Dir.cwd().readFileAlloc(io, path, a, .limited(128 * 1024 * 1024));
    return Data.analyze(a, input, limits);
}

pub fn check(io: Io, gpa: Allocator, args: []const Text) !void {
    if (args.len == 0 or args[0].len == 0) return error.InvalidArgument;
    const limits = try Limits.parse(args[1..]);
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const data = try read(io, arena.allocator(), args[0], limits);
    var buf: [8192]u8 = undefined;
    var stdout = Io.File.stdout().writerStreaming(io, &buf);
    const w = &stdout.interface;
    if (data.pairedRun()) {
        try w.print("Paired 95% intervals, candidate / baseline. Minimum RPS {d}, maximum p99 {d}", .{ limits.rps, limits.p99 });
        if (limits.cpu) |cpu| try w.print(", maximum CPU per request {d}", .{cpu});
        if (limits.rss) |rss| try w.print(", maximum RSS {d}", .{rss});
        try w.print(", minimum pairs {d}, minimum p99 observations {d}", .{ limits.min_pairs, limits.min_samples });
        try w.writeAll(".\n");
        if (limits.release_goals) try w.writeAll("httpz goals at eight clients require JSON rate 1.50× and CPU ≤0.80×, mixed rate 1.60× and CPU ≤0.75×. At 128 or more clients p99 must be ≤1.05×. Stricter user limits still apply.\n");
    }
    if (data.invalid_line != 0) try w.print("Invalid NDJSON record on line {d}\n", .{data.invalid_line});
    if (data.gap) |reason| try w.print("{s}\n", .{reason});
    if (data.rollout_summary) |s| {
        try w.print("{s} — {d} rollout samples, {d} failures, {d} spikes above {d} ms, maximum {d} ms, {d} missed, stop {s}\n", .{
            data.verdict().label(), data.probes.items.len, s.failures, s.spikes, s.max_latency_ms, s.max_elapsed_ms, s.missed_arrivals, @tagName(s.stop_reason),
        });
        try w.flush();
        return data.enforce(limits.strict);
    }
    for (data.rates.items) |row| {
        try w.print("{s} offered {d} req/s, achieved {d:.0}, p99 µs scheduled {d:.1}, delay {d:.1}, request {d:.1}, missed {d} · {s}\n", .{
            row.build, row.rate, row.achieved, row.scheduled, row.delay, row.request, row.missed, row.status,
        });
    }
    for (data.phases.items) |p| {
        if (p.healthy()) continue;
        try w.print("Failed {s} {s}/{s} run {d} ({d} errors", .{ p.build, p.workload, p.phase, p.paired_run_id, p.errors() });
        if (p.missed_arrivals) |missed| try w.print(", {d} missed of {d} scheduled", .{ missed, p.scheduled_requests });
        try w.writeAll(")\n");
    }
    for (data.comparisons.items) |row| {
        if (row.verdict == .observed or row.verdict == .unsupported) continue;
        const s = row.data;
        try w.print("{s} {s} vs {s}  {s}/{s}  pairs {d}/{d}  RPS [{d:.3}, {d:.3}]  {s}p99 [{d:.3}, {d:.3}]", .{
            row.verdict.label(), s.candidate_build, s.baseline_build,                                      s.workload,        s.phase,            s.valid_pairs, s.pairs_total,
            s.rps.ci95_low,      s.rps.ci95_high,   if (eq(s.workload, "rate_json")) "scheduled " else "", s.p99_us.ci95_low, s.p99_us.ci95_high,
        });
        if (row.requestP99(&data)) |r| try w.print("  request p99 {d:.3}× [{d:.3}, {d:.3}] (diagnostic)", .{ r.ratio_median, r.ci95_low, r.ci95_high });
        if (limits.cpu != null or limits.release_goals) {
            const cpu = s.cpu_us_per_req orelse Ratio{};
            if (cpu.pairs == s.pairs_total and cpu.pairs > 0) {
                try w.print("  CPU [{d:.3}, {d:.3}]", .{ cpu.ci95_low, cpu.ci95_high });
            } else try w.writeAll("  CPU unavailable");
        }
        if (limits.rss != null) {
            const rss = s.rss_kib orelse Ratio{};
            if (rss.pairs == s.pairs_total and rss.pairs > 0 and !eq(row.reason, "RSS unavailable")) {
                try w.print("  RSS [{d:.3}, {d:.3}]", .{ rss.ci95_low, rss.ci95_high });
            } else try w.writeAll("  RSS unavailable");
        }
        if (row.reason.len != 0) try w.print("  {s}", .{row.reason});
        try w.writeByte('\n');
    }
    if (data.builds.count() == 1 and !data.pairedRun()) try w.writeAll("Single target, correctness checks only. No baseline comparison.\n");
    if (data.soak) |s| {
        if (!s.healthy()) try w.print("Soak failed, {d} unexpected errors, FD leak {any}, memory growth {any}, idle spin {any}\n", .{ s.total_unexpected_errors, s.fd_leak_detected, s.rss_growth_detected, s.idle_spin_detected });
    }
    try w.print("{s} — {d} measured phases, {d} failed phases, {d} soak cycles ({d} failed), {d} comparisons passed, {d} regressions, {d} inconclusive\n", .{
        data.verdict().label(), data.measured, data.failed_phases, data.cycles.items.len, data.failed_cycles, data.passes, data.regressions, data.uncertain,
    });
    try w.flush();
    try data.enforce(limits.strict);
}

fn escape(w: *Writer, value: Text) !void {
    var start: usize = 0;
    for (value, 0..) |c, i| {
        const replacement: Text = switch (c) {
            '&' => "&amp;",
            '<' => "&lt;",
            '>' => "&gt;",
            '"' => "&quot;",
            39 => "&#39;",
            0...31, 127 => " ",
            else => continue,
        };
        try w.writeAll(value[start..i]);
        try w.writeAll(replacement);
        start = i + 1;
    }
    try w.writeAll(value[start..]);
}

fn pill(w: *Writer, v: Verdict) !void {
    try w.print("<span class='pill {s}'>{s}</span>", .{ @tagName(v), v.label() });
}

fn stat(w: *Writer, label: Text, n: u64, class: Text) !void {
    try w.print("<div class='{s}'><dt>{s}</dt><dd>{d}</dd></div>", .{ class, label, n });
}

fn position(value: f64) f64 {
    return if (value <= 0.5) 0 else if (value >= 2) 100 else 50 + @log2(value) * 50;
}

fn plot(w: *Writer, r: Ratio, threshold: ?f64, higher_better: bool, sensitive: bool, request: ?Ratio) !void {
    if (r.pairs == 0) return w.writeAll("<td>—</td>");
    const color = if (sensitive) "inconclusive" else if (threshold) |limit| @tagName(judge(r, limit, higher_better)) else "";
    try w.print("<td class='ratio {s}'>", .{color});
    if (request != null) try w.writeAll("<small>Scheduled p99</small>");
    try w.print("<b>{d:.3}×</b>", .{r.ratio_median});
    if (r.pairs >= 2) try w.print("<span>[{d:.3}, {d:.3}]</span>", .{ r.ci95_low, r.ci95_high });
    const left = position(r.ci95_low);
    try w.print("<div class='plot' aria-hidden='true'><i style='left:{d:.2}%;width:{d:.2}%'></i><em style='left:{d:.2}%'></em></div>", .{
        left, position(r.ci95_high) - left, position(r.ratio_median),
    });
    try w.print("<small>{d:.2} → {d:.2}</small>", .{ r.baseline_median, r.candidate_median });
    if (request) |req| {
        try w.print("<small>Request p99 · diagnostic</small><strong>{d:.3}×</strong><span>[{d:.3}, {d:.3}]</span><small>{d:.2} → {d:.2}</small>", .{
            req.ratio_median, req.ci95_low, req.ci95_high, req.baseline_median, req.candidate_median,
        });
    }
    try w.writeAll("</td>");
}

fn workloadCell(w: *Writer, name: Text, phase: Text, target: Text) !void {
    try w.writeAll("<th scope='row'>");
    try escape(w, name);
    if (!eq(phase, "measure")) {
        try w.writeAll(" · ");
        try escape(w, phase);
    }
    try w.writeAll("<small>");
    try escape(w, target);
}

fn placementLabel(w: *Writer, p: Phase) !void {
    if (p.client_cpus) |list| {
        try w.writeAll(" · Client CPUs ");
        try escape(w, list);
    }
    if (p.server_cpus) |list| {
        try w.writeAll(" · Server CPUs ");
        try escape(w, list);
    }
}

fn comparisonHeader(w: *Writer) !void {
    try w.writeAll(
        \\<section><div class="bar"><div><h2>Paired comparisons</h2>
        \\<p>Candidate divided by baseline. Dots mark median ratios and bars show 95% intervals.
        \\The center is 1× on a log scale from 0.5× to 2×. Values outside the scale sit at its edges.</p></div>
        \\<div class="tools" hidden><input type="search" placeholder="Find a workload" aria-label="Filter comparison rows">
        \\<label><input type="checkbox"> Needs review</label><output aria-live="polite"></output></div></div>
        \\<div class="table" tabindex="0" role="region" aria-label="Paired performance results">
        \\<table><thead><tr><th>Workload</th><th>Pairs</th><th>Requests/s ↑</th><th>p99 · µs ↓</th><th>CPU · µs/req ↓</th><th>RSS · KiB ↓</th><th>Verdict</th></tr></thead><tbody>
    );
}
fn comparisonRows(w: *Writer, d: *const Data) !void {
    for (d.comparisons.items) |row| {
        const s = row.data;
        if (eq(s.baseline_build, s.candidate_build) or row.verdict == .observed) continue;
        try w.print("<tr data-review='{s}' class='{s}'>", .{
            if (row.verdict == .pass or row.verdict == .unsupported) "no" else "yes",
            if (s.order_sensitive) "order" else "",
        });
        try workloadCell(w, s.workload, s.phase, s.baseline_build);
        try w.writeAll(" → ");
        try escape(w, s.candidate_build);
        if (s.matched_downloads) try w.writeAll(" · matched downloads");
        if (s.matched_uploads) try w.writeAll(" · matched uploads");
        try w.print("</small></th><td>{d} / {d}</td>", .{ s.valid_pairs, s.pairs_total });
        if (row.verdict == .unsupported or row.verdict == .incomplete or row.verdict == .failed) {
            try w.writeAll("<td colspan='4'>No reliable comparison</td>");
        } else {
            try plot(w, s.rps, (Limits{}).rps, true, s.order_sensitive or s.host_limited, null);
            try plot(w, s.p99_us, (Limits{}).p99, false, s.order_sensitive or s.host_limited, row.requestP99(d));
            try plot(w, s.cpu_us_per_req orelse .{}, null, false, false, null);
            try plot(w, s.rss_kib orelse .{}, null, false, false, null);
        }
        try w.writeAll("<td>");
        try pill(w, row.verdict);
        if (row.reason.len > 0) try w.print("<small class='warn'>{s}</small>", .{row.reason});
        if (row.previous) |prev| {
            try w.writeAll("<small>Change vs ");
            try escape(w, prev.revision);
            try w.print(" · rate {d:.3}× · p99 {d:.3}×", .{ s.rps.candidate_median / prev.rate, s.p99_us.candidate_median / prev.p99 });
            if (prev.cpu) |old| if (Release.optionalMedian(s.cpu_us_per_req, s.pairs_total)) |new| try w.print(" · CPU {d:.3}×", .{new / old});
            if (prev.rss) |old| if (Release.optionalMedian(s.rss_kib, s.pairs_total)) |new| try w.print(" · RSS {d:.3}×", .{new / old});
            try w.writeAll("</small>");
        }
        try w.writeAll("</td></tr>");
    }
}
fn comparisonEnd(w: *Writer) !void {
    try w.writeAll(
        \\</tbody></table></div><div class="note">Absolute medians appear below each chart, baseline → candidate.
        \\A pass requires the throughput interval at or above 0.95× and the p99 interval at or below 1.10×.
        \\CPU and RSS are informational here. One pair, a threshold-crossing interval, generator saturation or a run-order effect leaves a result inconclusive.
        \\A dash means no measurement was available.</div></section>
    );
}

fn meter(w: *Writer, value: f64, maximum: f64, latency: bool) !void {
    const width = if (maximum > 0) 100 * @min(1, value / maximum) else 0;
    try w.print("<div aria-hidden='true' class='meter{s}'><i style='width:{d:.2}%'></i></div>", .{ if (latency) " time" else "", width });
}

fn renderPhases(w: *Writer, d: *const Data, collapse: bool) !void {
    if (collapse) {
        try w.writeAll("<details><summary>Individual measurements</summary>");
    } else {
        try w.writeAll("<section><div class='bar'><h2>Individual measurements</h2></div>");
    }
    try w.writeAll(
        \\<div class="table" tabindex="0" role="region" aria-label="Individual measurements">
        \\<table><thead><tr><th>Workload</th><th>Run ID</th><th>Clients</th><th>Successes</th>
        \\<th>Requests/s</th><th>p50 · µs</th><th>p99 · µs</th><th>Server CPU · µs/req</th><th>RSS · KiB</th><th>Threads</th><th>TIME_WAIT</th><th>Result</th></tr></thead><tbody>
    );
    for (d.phases.items) |p| {
        if (eq(p.phase, "warmup") and p.healthy()) continue;
        try w.writeAll("<tr>");
        try workloadCell(w, p.workload, p.phase, p.build);
        if (p.scheduler.len != 0 and !eq(p.scheduler, p.build)) {
            try w.writeAll(" · ");
            try escape(w, p.scheduler);
        }
        if (p.offered_rps != 0) try w.print(" · {d} req/s offered", .{p.offered_rps});
        if (p.schedule_delay_us) |delay| try w.print(" · start delay p99 {d} µs", .{delay.p99});
        if (p.request_latency_us) |req| try w.print(" · request p99 {d} µs", .{req.p99});
        if (p.missed_arrivals) |missed| try w.print(" · {d} missed arrivals", .{missed});
        if (p.idle_rounds) |rounds| try w.print(" · {d} idle peers × {d} rounds · {d} reuse samples · {d} ms wait", .{ p.idle_peers, rounds, p.reused_requests, p.idle_wait_ms orelse 0 });
        if (p.configured_workers) |workers| if (eq(p.scheduler, "epoll")) {
            if (workers == 0) try w.writeAll(" · automatic pool") else try w.print(" · {d} workers", .{workers});
        };
        if (p.traffic) |v| try w.print(" · {d} JSON · {d} echo · {d} upload · {d} download", .{ v.json, v.echo, v.multipart, v.download });
        if (p.app) |v| try w.print(" · {d} account · {d} JSON POST · {d} multipart · {d} HTML · {d} CSS · {d} JS", .{ v.account, v.json_post, v.multipart, v.html, v.css, v.js });
        if (p.startup) |meta| {
            try w.print(" · {d} independent starts · rate excludes process launch", .{meta.samples});
            if (p.connection_limit) |limit| try w.print(" · connection limit {d}", .{limit});
            if (eq(p.workload, startup.first)) {
                try w.print("<br>Launch to TCP p50 / p99 · {d} / {d} µs<br>Launch to response p50 / p99 · {d} / {d} µs<br>{d} refused dials before readiness", .{
                    meta.launch_to_connect_us.p50,  meta.launch_to_connect_us.p99,
                    meta.launch_to_response_us.p50, meta.launch_to_response_us.p99,
                    meta.connection_refusals,
                });
            }
        }
        if (p.download) |meta| {
            try w.print(" · matched download · {d} KiB", .{meta.payload_bytes / 1024});
        }
        if (p.upload) |meta| {
            if (meta.matched) try w.writeAll(" · matched upload");
            try w.print(" · {d} KiB file", .{meta.file_bytes / 1024});
        }
        try w.print("</small></th><td>{d}", .{p.paired_run_id});
        if (p.order_index) |idx| try w.print("<small>Order {d}</small>", .{idx +| 1});
        try w.print("</td><td>{d}</td><td>{d}", .{ p.clients, p.successes });
        if (p.attempts) |n| try w.print("<small>{d} attempts</small>", .{n});
        try w.writeAll("</td>");
        if (snapshot(p.phase)) {
            try w.writeAll("<td colspan='4'>Resource snapshot</td>");
        } else {
            try w.print("<td><b>{d:.2}</b>", .{p.rps});
            try meter(w, p.rps, d.max_rps, false);
            try w.print("</td><td>{d}</td><td><b>{d}</b>", .{ p.latency_us.p50, p.latency_us.p99 });
            try meter(w, @floatFromInt(p.latency_us.p99), @floatFromInt(d.max_p99), true);
            try w.writeAll("</td>");
            if (p.cpu_us_per_req != null and p.startup == null) try w.print("<td>{d:.2}", .{p.cpu_us_per_req.?}) else try w.writeAll("<td>—");
            if (p.server_cpu_ticks) |ticks| {
                if (ticks.usable() and p.successes != 0 and p.cpu_us_per_req != null and p.startup == null) {
                    const unit = 1e6 / @as(f64, @floatFromInt(ticks.per_second)) / @as(f64, @floatFromInt(p.successes));
                    try w.print("<small>User ≈{d:.2} · System ≈{d:.2}</small><small>{d} ticks/s</small>", .{
                        unit * @as(f64, @floatFromInt(ticks.user)),
                        unit * @as(f64, @floatFromInt(ticks.system)),
                        ticks.per_second,
                    });
                }
            }
            if ((p.upload != null or p.download != null) and p.cpu_us_per_gib != null) try w.print("<small>{d:.0} µs/GiB</small>", .{p.cpu_us_per_gib.?});
            if (p.client_cpu_us != null and p.startup == null) try w.print("<small>Client {d:.2} ms</small>", .{@as(f64, @floatFromInt(p.client_cpu_us.?)) / 1000});
            try w.writeAll("</td>");
        }
        if (p.rss_kib != null and p.startup == null) try w.print("<td>{d}</td>", .{p.rss_kib.?}) else try w.writeAll("<td>—</td>");
        if (p.threads != null and p.startup == null) try w.print("<td>{d}</td>", .{p.threads.?}) else try w.writeAll("<td>—</td>");
        try w.writeAll("<td>");
        if (p.time_wait_before) |before| try w.print("{d} → ", .{before});
        if (p.time_wait) |after| try w.print("{d}", .{after}) else try w.writeAll("—");
        try w.writeAll("</td><td>");
        try pill(w, if (p.healthy()) .pass else .failed);
        if (p.saturation.client_cpu) try w.writeAll("<small class='warn'>Generator CPU near capacity</small>");
        if (p.saturation.server_cpu) try w.writeAll("<small>Server CPU near capacity</small>");
        if (p.saturation.time_wait) try w.writeAll("<small class='warn'>TIME_WAIT near capacity</small>");
        inline for (@typeInfo(common.ErrorsByStage).@"struct".field_names) |stage| {
            const errors = @field(p.errors_by_stage, stage);
            if (errors > 0) try w.print("<small>{s} · {d}</small>", .{ stage, errors });
        }
        if (p.scheduled_requests != 0 and p.scheduled_requests != p.successes)
            try w.print("<small>{d} scheduled</small>", .{p.scheduled_requests});
        try w.writeAll("</td></tr>");
    }
    try w.writeAll(
        \\</tbody></table></div><div class='note'>Bars are relative to the largest measured value in each column.
        \\Order 1 ran first. Server user and system CPU per request are approximate. Individual ticks can make the split differ from the total.
        \\Client CPU is the total for the phase. TIME_WAIT counts cover the entire host,
        \\with before → after values when available. Successful warmups are omitted. A dash indicates an unavailable reading.</div>
    );
    try w.writeAll(if (collapse) "</details>" else "</section>");
}

fn renderRollout(w: *Writer, d: *const Data) !void {
    try w.writeAll("<section><h2>Latency spikes and failed requests</h2>");
    if (d.rollout_summary) |s| {
        try w.print("<p>One GET every {d} ms · {d} ms timeout · {d} missed · stop {s}</p>", .{ s.interval_ms, s.timeout_ms, s.missed_arrivals, @tagName(s.stop_reason) });
        try w.print("<p>Allowed up to {d} requests above {d} ms and {d} failed requests.</p>", .{ s.max_spikes, s.max_latency_ms, s.max_failures });
    }
    var shown: usize = 0;
    for (d.probes.items) |p| {
        if (!p.spike and p.ok) continue;
        if (shown == 0) try w.writeAll(
            \\<div class="table" tabindex="0" role="region" aria-label="Rollout anomalies"><table><thead>
            \\<tr><th>Index</th><th>Start · Unix ms</th><th>Elapsed · ms</th><th>Status</th><th>Spike</th><th>Failure</th></tr></thead><tbody>
        );
        if (shown == 100) break;
        shown += 1;
        try w.print("<tr><th scope='row'>{d}</th><td>{d}</td><td>{d}</td><td>", .{ p.index, p.started_ms, p.elapsed_ms });
        if (p.status) |code| try w.print("{d}", .{code}) else try w.writeAll("—");
        try w.print("</td><td>{s}</td><td>{s}</td></tr>", .{ if (p.spike) "Yes" else "No", if (p.failure) |f| @tagName(f) else "—" });
    }
    if (shown == 0) try w.writeAll("<p>No anomalies recorded.</p>") else try w.writeAll("</tbody></table></div><p>Up to 100 observations shown. See the NDJSON for all samples.</p>");
    try w.writeAll("</section>");
}

fn renderSoak(w: *Writer, d: *const Data) !void {
    try w.writeAll("<section><div class='bar'><div><h2>Recovery after each cycle</h2>");
    if (d.soak) |s| {
        try w.print("<p>{d:.1} s elapsed · {d} → {d} file descriptors · {d:.3}% idle CPU · {d} unexpected errors</p>", .{ s.total_elapsed_s, s.initial_fds, s.final_fds, s.idle_cpu_pct, s.total_unexpected_errors });
        if (s.fd_leak_detected) try w.writeAll("<p>File descriptor leak detected.</p>");
        if (s.rss_growth_detected) try w.writeAll("<p>Sustained memory growth detected.</p>");
        if (s.idle_spin_detected) try w.writeAll("<p>Excess idle CPU detected.</p>");
    }
    try w.writeAll(
        \\</div></div><div class="table" tabindex="0" role="region" aria-label="Soak measurements">
        \\<table><thead><tr><th>Cycle ID</th><th>JSON requests</th><th>Rejected</th><th>Recovery</th><th>Active</th><th>FDs</th><th>RSS · KiB</th><th>Threads</th><th>Result</th></tr></thead><tbody>
    );
    var maximum: u64 = 0;
    for (d.cycles.items) |cycle| maximum = @max(maximum, cycle.rss_kib);
    for (d.cycles.items) |c| {
        try w.print("<tr><th scope='row'>{d}</th><td>{d}</td><td>{d}</td><td>{d}</td>", .{ c.cycle, c.json_successes, c.burst_rejected, c.recovery_ok });
        if (c.server_active_connections < 0) try w.writeAll("<td>Missing</td>") else try w.print("<td>{d}</td>", .{c.server_active_connections});
        try w.print("<td>{d}</td><td>{d}", .{ c.fds, c.rss_kib });
        try meter(w, @floatFromInt(c.rss_kib), @floatFromInt(maximum), false);
        try w.print("</td><td>{d}</td><td>", .{c.threads});
        try pill(w, if (c.ok and c.server_active_connections == 0) .pass else .failed);
        try w.writeAll("</td></tr>");
    }
    try w.writeAll("</tbody></table></div></section>");
}

const template = @embedFile("report.html");
fn renderTimings(w: *Writer, records: []const TimingRecord) !void {
    if (records.len == 0) return;
    try w.writeAll(
        \\<section><h2>Server timings</h2>
        \\<p>Each snapshot covers the fixture since launch, including warmup and earlier phases.
        \\Wall times include blocked I/O. Handler time can overlap socket operations.
        \\A dispatch uses either queue or handoff. A dash means no timing samples.
        \\Where available, p99 is shown as a histogram bucket range. Snapshots read each bucket separately.</p>
        \\<div class="table" tabindex="0" role="region" aria-label="Cumulative server timings">
        \\<table><thead><tr><th>Workload</th><th>Run ID</th><th>Ready queue</th><th>Worker handoff</th>
        \\<th>Handler</th><th>Socket read</th><th>Socket write</th></tr></thead><tbody>
    );
    for (records) |r| {
        try w.writeAll("<tr>");
        try workloadCell(w, r.workload, r.phase, r.build);
        try w.print("</small></th><td>{d}</td>", .{r.paired_run_id});
        inline for (timing_stages) |name| {
            const n = @field(r.metrics, name ++ "_count") orelse 0;
            if (n > 0) {
                const us = @as(f64, @floatFromInt(@field(r.metrics, name ++ "_total_ns").?)) / @as(f64, @floatFromInt(n)) / 1000;
                const max = @as(f64, @floatFromInt(@field(r.metrics, name ++ "_max_ns").?)) / 1000;
                try w.print("<td>{d:.3} µs mean<small>{d:.3} µs max · {d} calls</small>", .{ us, max, n });
                if (comptime @hasField(@TypeOf(r.metrics), name ++ "_log2_us")) {
                    if (@field(r.metrics, name ++ "_log2_us")) |bins| try histogramP99(w, &bins);
                }
                try w.writeAll("</td>");
            } else try w.writeAll("<td>—</td>");
        }
        try w.writeAll("</tr>");
    }
    try w.writeAll("</tbody></table></div></section>");
}

const marker = "<!--content-->";
const split = blk: {
    @setEvalBranchQuota(100_000);
    break :blk std.mem.indexOf(u8, template, marker).?;
};
fn render(w: *Writer, d: *const Data) !void {
    try w.writeAll(template[0..split]);
    const comparison = d.pairedRun();
    const has_phases = d.phases.items.len != 0;
    const has_soak = d.soak != null or d.cycles.items.len > 0;
    const has_rollout = d.rollout_summary != null or d.probes.items.len > 0;
    const title: Text = if (has_rollout) "Rollout monitoring" else if (comparison) "Performance comparison" else if (has_phases) "HTTP performance" else "Soak &amp; recovery";
    try w.print("<div class='eyebrow'>Benchmark results</div><div class='heading'><h1>{s}</h1>", .{title});
    try pill(w, d.verdict());
    try w.writeAll("</div><p class='id'>");
    const revision = if (has_phases) d.phases.items[0].revision else if (d.soak) |s| s.revision else if (d.rollout_summary) |s| s.revision else "";
    const version = if (has_phases) d.phases.items[0].zig_version else if (d.soak) |s| s.zig_version else if (d.rollout_summary) |s| s.zig_version else "";
    if (version.len > 0) {
        try w.writeAll("Zig ");
        try escape(w, version);
    }
    if (revision.len > 0) {
        try w.writeAll(" · Revision ");
        try escape(w, revision);
    }
    if (has_phases) {
        try placementLabel(w, d.phases.items[0]);
        if (d.phases.items[0].seed) |seed| try w.print(" · Seed {d}", .{seed});
    } else if (d.soak) |s| {
        if (s.scheduler.len > 0) {
            try w.writeAll(" · ");
            try escape(w, s.scheduler);
        }
    }
    try w.writeAll("</p>");
    if (has_phases and !comparison) try w.writeAll("<p>Single target. The verdict covers request correctness only.</p>");
    if (d.invalid_line != 0) try w.print("<div class='alert failed'>Malformed record on line {d}. The available measurements are partial.</div>", .{d.invalid_line});
    if (d.gap) |reason| try w.print("<div class='alert incomplete'>{s}. The run cannot establish a comparison.</div>", .{reason});
    if (d.failed_phases > 0) try w.print("<div class='alert failed'>{d} failed phases. See individual measurements for error counts by stage.</div>", .{d.failed_phases});
    try w.writeAll("<dl>");
    if (has_rollout) {
        try stat(w, "Samples", d.probes.items.len, "");
        if (d.rollout_summary) |s| {
            try stat(w, "Failures", s.failures, if (s.failures <= s.max_failures) "pass" else "failed");
            try stat(w, "Latency spikes", s.spikes, if (s.spikes <= s.max_spikes) "pass" else "failed");
            try stat(w, "Peak latency · ms", s.max_elapsed_ms, "");
        }
    }
    if (comparison) {
        try stat(w, "Passed", d.passes, "pass");
        try stat(w, "Inconclusive", d.uncertain, "inconclusive");
        try stat(w, "Regressions", d.regressions, "regression");
    }
    if (has_phases) {
        if (!comparison) {
            try stat(w, "Successful requests", d.requests, "");
            try stat(w, "Highest p99 · µs", d.max_p99, "");
        }
        try stat(w, "Measured phases", d.measured, "");
        try stat(w, "Failed phases", d.failed_phases, if (d.failed_phases == 0) "pass" else "failed");
    }
    if (has_soak) {
        try stat(w, "Cycles", d.cycles.items.len, "");
        try stat(w, "Failed cycles", d.failed_cycles, if (d.failed_cycles == 0) "pass" else "failed");
    }
    try w.writeAll("</dl>");
    if (comparison and d.comparisons.items.len != 0) {
        try comparisonHeader(w);
        try comparisonRows(w, d);
        try comparisonEnd(w);
    }
    if (has_rollout) try renderRollout(w, d);
    if (has_soak) try renderSoak(w, d);
    try renderRates(w, d.rates.items);
    try renderTimings(w, d.timings.items);
    if (has_phases) try renderPhases(w, d, comparison and d.gap == null and d.failed_phases == 0);
    try w.writeAll(template[split + marker.len ..]);
}

/// Keep each run's own pairs and verdict. Files may use different builds,
/// workloads, sample counts or clock settings and cannot be pooled.
pub fn history(io: Io, gpa: Allocator, args: []const Text) !void {
    if (args.len < 4 or !eq(args[args.len - 2], "--html")) return error.InvalidArgument;
    const destination = args[args.len - 1];
    const cwd = Io.Dir.cwd();
    var output = try cwd.createFileAtomic(io, destination, .{ .replace = true });
    defer output.deinit(io);
    var buf: [16384]u8 = undefined;
    var writer = output.file.writerStreaming(io, &buf);
    const w = &writer.interface;
    try w.writeAll(template[0..split]);
    try w.writeAll("<div class='eyebrow'>Benchmark results</div><h1>Regression history</h1><p>Runs appear in input order. Verdicts use each run’s own baseline. Filter by workload to follow it across revisions.</p>");
    try w.writeAll("<p>Changes compare candidate medians with the previous matching timed setup. These descriptive ratios have no paired confidence interval and do not affect verdicts.</p>");
    var storage = std.heap.ArenaAllocator.init(gpa);
    defer storage.deinit();
    var trends: Trends = .empty;
    try comparisonHeader(w);
    for (args[0 .. args.len - 2], 1..) |path, i| {
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();
        const a = arena.allocator();
        const source = try cwd.realPathFileAlloc(io, path, a);
        if (cwd.realPathFileAlloc(io, destination, a)) |existing| {
            if (eq(source, existing)) return error.InvalidArgument;
        } else |err| if (err != error.FileNotFound) return err;
        const d = try read(io, a, path, .{});
        if (d.invalid_line != 0 or d.gap != null) return error.InvalidRecord;
        if (!d.pairedRun() or d.comparisons.items.len == 0) return error.MissingPairs;
        const first = d.phases.items[0];
        try w.print("<tr class='run'><th colspan='7' scope='rowgroup'>{d} · ", .{i});
        try escape(w, std.fs.path.basename(path));
        try w.writeAll(" · ");
        try pill(w, d.verdict());
        try w.print("<small>{d} regressions · {d} inconclusive · {d} failed phases · ", .{ d.regressions, d.uncertain, d.failed_phases });
        try escape(w, first.revision);
        try placementLabel(w, first);
        try w.writeAll("</small></th></tr>");
        for (d.comparisons.items) |*row| try updateTrend(storage.allocator(), a, &trends, &d, row);
        try comparisonRows(w, &d);
    }
    try comparisonEnd(w);
    try w.writeAll(template[split + marker.len ..]);
    try w.flush();
    try output.replace(io);
}

pub fn run(io: Io, gpa: Allocator, args: []const Text) !void {
    if (args.len != 3 or !eq(args[1], "--html") or args[0].len == 0 or args[2].len == 0) return error.InvalidArgument;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const cwd = Io.Dir.cwd();
    const source = try cwd.realPathFileAlloc(io, args[0], a);
    if (cwd.realPathFileAlloc(io, args[2], a)) |existing| {
        if (eq(source, existing)) return error.InvalidArgument;
    } else |err| if (err != error.FileNotFound) return err;
    const data = try read(io, a, args[0], .{});
    var output = try cwd.createFileAtomic(io, args[2], .{ .replace = true });
    defer output.deinit(io);
    var buf: [16384]u8 = undefined;
    var writer = output.file.writerStreaming(io, &buf);
    try render(&writer.interface, &data);
    try writer.interface.flush();
    try output.replace(io);
}

const t = std.testing;
const good_phase = Phase{
    .rss_kib = 4096,
    .build = "candidate",
    .workload = "get",
    .phase = "measure",
    .paired_run_id = 0,
    .successes = 12,
    .rps = 100,
    .latency_us = .{ .p99 = 12 },
    .ok = true,
};

fn ratio(low: f64, high: f64) Ratio {
    return .{
        .pairs = 2,
        .ci95_low = low,
        .ci95_high = high,
        .ratio_median = (low + high) / 2,
        .baseline_median = 100,
        .candidate_median = (low + high) * 50,
    };
}

const good_summary = Summary{
    .workload = "get",
    .phase = "measure",
    .candidate_build = "candidate",
    .baseline_build = "baseline",
    .pairs_total = 2,
    .valid_pairs = 2,
    .rps = ratio(0.97, 1.04),
    .p99_us = ratio(0.98, 1.08),
};

fn record(out: *Writer, value: anytype) !void {
    try std.json.Stringify.value(value, .{}, out);
    try out.writeByte('\n');
}

fn fixture(a: Allocator, summary: ?Summary) !Text {
    var input: Writer.Allocating = .init(a);
    for (0..2) |id| {
        for ([_]Text{ "baseline", "candidate" }, 0..) |build, position_index| {
            var p = good_phase;
            p.build = build;
            p.paired_run_id = id;
            p.order_index = position_index ^ id;
            p.pairs_total = 2;
            p.scenario_count = 1;
            p.paired = true;
            try record(&input.writer, p);
        }
    }
    if (summary) |s| try record(&input.writer, s);
    return input.written();
}

test "generator saturation overrides clean ratios and transfers require identical settings" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var s = good_summary;
    s.host_limited = true;
    const limited = try Data.analyze(a, try fixture(a, s), .{});
    try t.expectError(error.Inconclusive, limited.enforce(true));
    const c = downloads.cases[0];
    var p = good_phase;
    p.workload = c.name;
    p.download = .{ .path = c.path, .source = c.source, .payload_bytes = c.len, .duration_ms = 1000, .requests_per_client = null };
    p.bytes = c.len * p.successes;
    p.clients = 4;
    var d: Data = .{};
    try d.addPhase(a, p);
    p.paired_run_id = 1;
    p.download.?.duration_ms = 2000;
    try d.addPhase(a, p);
    try t.expect(d.gap != null);
    p.client_cpus = "2";
    try t.expectError(error.InvalidRecord, d.addPhase(a, p));
}

test "CPU tick diagnostics use successful requests and never replace total CPU" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = good_phase;
    p.successes = 100_000;
    p.cpu_us_per_req = 4.51;
    p.server_cpu_ticks = .{ .user = 15, .system = 30, .per_second = 100 };
    var input: Writer.Allocating = .init(a);
    try record(&input.writer, p);
    const d = try Data.analyze(a, input.written(), .{});
    try d.enforce(true);
    var html: Writer.Allocating = .init(a);
    try renderPhases(&html.writer, &d, false);
    try t.expect(std.mem.indexOf(u8, html.written(), "<td>4.51<small>User ≈1.50 · System ≈3.00</small><small>100 ticks/s</small>") != null);
    const row = &d.phases.items[0];
    for ([_]?common.CpuTicks{ null, .{ .user = 8, .system = 2, .per_second = 100 }, .{ .user = 8, .system = 50, .per_second = 0 } }) |ticks| {
        row.server_cpu_ticks = ticks;
        var other: Writer.Allocating = .init(a);
        try renderPhases(&other.writer, &d, false);
        try t.expect(std.mem.indexOf(u8, other.written(), "<td>4.51</td>") != null);
    }
}

test "paired gates use confidence bounds, custom limits and optional CPU" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input = try fixture(a, good_summary);
    const good = try Data.analyze(a, input, .{});
    try good.enforce(true);
    try t.expectEqual(1, good.passes);
    const slow = try Data.analyze(a, input, .{ .rps = 1.05 });
    try t.expectError(error.Regression, slow.enforce(false));
    const late = try Data.analyze(a, input, .{ .p99 = 0.97 });
    try t.expectError(error.Regression, late.enforce(false));
    const uncertain = try Data.analyze(a, input, .{ .p99 = 1.02 });
    try uncertain.enforce(false);
    try t.expectError(error.Inconclusive, uncertain.enforce(true));
    const missing = try Data.analyze(a, input, .{ .cpu = 1.1 });
    try t.expectError(error.Inconclusive, missing.enforce(true));
    var cpu = good_summary;
    cpu.cpu_us_per_req = ratio(1.12, 1.15);
    const measured = try fixture(a, cpu);
    try (try Data.analyze(a, measured, .{})).enforce(true);
    try t.expectError(error.Regression, (try Data.analyze(a, measured, .{ .cpu = 1.1 })).enforce(false));
}

test "RSS checks require complete positive samples and use the paired interval" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const limits = try Limits.parse(&.{ "--max-rss-ratio", "1.1" });
    try t.expectError(error.InvalidArgument, Limits.parse(&.{ "--max-rss-ratio", "0" }));
    var s = good_summary;
    try t.expectError(error.Inconclusive, (try Data.analyze(a, try fixture(a, s), limits)).enforce(true));
    s.rss_kib = ratio(0.95, 1.07);
    const input = try fixture(a, s);
    try (try Data.analyze(a, input, limits)).enforce(true);
    const missing = try std.mem.replaceOwned(u8, a, input, "\"rss_kib\":4096", "\"rss_kib\":0");
    try t.expectError(error.Inconclusive, (try Data.analyze(a, missing, limits)).enforce(true));
    s.rss_kib = ratio(1.09, 1.11);
    try t.expectError(error.Inconclusive, (try Data.analyze(a, try fixture(a, s), limits)).enforce(true));
    s.rss_kib = ratio(1.12, 1.15);
    const regression = try fixture(a, s);
    try (try Data.analyze(a, regression, .{})).enforce(true);
    try t.expectError(error.Regression, (try Data.analyze(a, regression, limits)).enforce(false));
}

test "an order effect or one pair cannot establish a difference" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var summary = good_summary;
    summary.order_sensitive = true;
    summary.rps = ratio(0.48, 0.65);
    const data = try Data.analyze(a, try fixture(a, summary), .{});
    try t.expectError(error.Inconclusive, data.enforce(true));
    var html: Writer.Allocating = .init(a);
    try render(&html.writer, &data);
    try t.expect(std.mem.indexOf(u8, html.written(), "Run order affects results") != null);
    var one = summary.rps;
    one.pairs = 1;
    try t.expectEqual(Verdict.inconclusive, judge(one, 0.95, true));
}

test "missing summaries, partial comparisons and repeated run IDs fail even without strict" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw = try fixture(a, null);
    const first = raw[0 .. std.mem.indexOfScalar(u8, raw, '\n').? + 1];
    for ([_]Text{ first, raw, raw[first.len..], try std.mem.concat(a, u8, &.{ raw, first }) }) |truncated| {
        const data = try Data.analyze(a, truncated, .{});
        try t.expectError(error.MissingPairs, data.enforce(false));
    }
    var summary = good_summary;
    summary.valid_pairs = 1;
    const data = try Data.analyze(a, try fixture(a, summary), .{});
    try t.expectError(error.MissingPairs, data.enforce(false));
    var p = good_phase;
    p.scenario_count = 2;
    const partial = try Data.analyze(a, try std.json.Stringify.valueAlloc(a, p, .{}), .{});
    try t.expectError(error.MissingPairs, partial.enforce(false));
}

test "single-target correctness, failed warmups, stage errors and scheduled drops" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const raw = try std.json.Stringify.valueAlloc(a, good_phase, .{});
    const single = try Data.analyze(a, raw, .{});
    try single.enforce(true);
    var p = good_phase;
    p.errors_by_stage.timeout = 2;
    try t.expectError(error.FailedRun, (try Data.analyze(a, try std.json.Stringify.valueAlloc(a, p, .{}), .{})).enforce(false));
    p.errors_by_stage = .{};
    p.scheduled_requests = 20;
    try t.expectError(error.FailedRun, (try Data.analyze(a, try std.json.Stringify.valueAlloc(a, p, .{}), .{})).enforce(false));
    p = good_phase;
    p.phase = "warmup";
    p.ok = false;
    var input: Writer.Allocating = .init(a);
    try record(&input.writer, p);
    try record(&input.writer, good_phase);
    try t.expectError(error.FailedRun, (try Data.analyze(a, input.written(), .{})).enforce(false));
}

test "unavailable streaming targets and idle resource snapshots do not create regressions" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var input: Writer.Allocating = .init(a);
    var p = good_phase;
    p.phase = "fresh";
    p.successes = 0;
    p.rps = 0;
    try record(&input.writer, p);
    p.build = "baseline";
    try record(&input.writer, p);
    var s = good_summary;
    s.phase = "fresh";
    s.pairs_total = 1;
    s.valid_pairs = 0;
    s.rps = .{};
    s.p99_us = .{};
    try record(&input.writer, s);
    p = good_phase;
    p.workload = "stream_upload_1m";
    p.streaming = true;
    try record(&input.writer, p);
    s.workload = p.workload;
    s.phase = p.phase;
    try record(&input.writer, s);
    const d = try Data.analyze(a, input.written(), .{});
    try d.enforce(true);
    try t.expectEqual(Verdict.observed, d.comparisons.items[0].verdict);
    try t.expectEqual(Verdict.unsupported, d.comparisons.items[1].verdict);
    try t.expectEqual(0, d.passes);
}

test "matched uploads require the probe, byte counts and both measurements" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const case = uploads.cases[1];
    var p = good_phase;
    p.workload = case.name;
    p.clients = 4;
    p.bytes = p.successes * case.bodyLen();
    p.upload = .{
        .matched = true,
        .corruption_rejected = true,
        .file_bytes = case.size,
        .body_bytes = case.bodyLen(),
        .path = "/stream-upload",
        .duration_ms = null,
        .requests_per_client = 3,
    };
    try t.expect(p.healthy());
    p.bytes.? -= 1;
    try t.expect(!p.healthy());
    p.bytes.? += 1;
    p.upload.?.corruption_rejected = false;
    try t.expect(!p.healthy());
    p.upload.?.corruption_rejected = true;
    p.upload.?.duration_ms = 100;
    try t.expect(!p.healthy());
    p.upload.?.requests_per_client = null;
    try t.expect(p.healthy());
    var input: Writer.Allocating = .init(a);
    try record(&input.writer, p);
    var other = good_phase;
    other.build = "baseline";
    try record(&input.writer, other);
    var s = good_summary;
    s.workload = case.name;
    s.matched_uploads = true;
    s.valid_pairs = 0;
    s.rps = .{};
    s.p99_us = .{};
    try record(&input.writer, s);
    const d = try Data.analyze(a, input.written(), .{});
    try t.expectEqual(Verdict.incomplete, d.comparisons.items[0].verdict);
}

test "soak cycle and summary must both be healthy" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cycle =
        \\{"record_type":"soak_cycle","cycle":0,"ok":true,"server_active_connections":0,"fds":14,"threads":6,"rss_kib":1000,"json_successes":12,"burst_rejected":8,"recovery_ok":2}
    ;
    const failed =
        \\{"record_type":"soak_summary","cycles_completed":1,"failed_cycles":0,"total_elapsed_s":20,"total_unexpected_errors":0,"initial_fds":14,"final_fds":14,"idle_cpu_pct":0.5,"rss_growth_detected":true,"ok":true}
    ;
    try t.expectError(error.MissingPairs, (try Data.analyze(a, cycle, .{})).enforce(false));
    const d = try Data.analyze(a, cycle ++ "\n" ++ failed, .{});
    try t.expectError(error.FailedRun, d.enforce(false));
    var output: Writer.Allocating = .init(a);
    try render(&output.writer, &d);
    try t.expect(std.mem.indexOf(u8, output.written(), "Sustained memory growth") != null);
}

test "trailing malformed input remains inspectable, labels escape and source is preserved" {
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = good_phase;
    p.workload = "<script>alert('oops')&</script>";
    var raw: Writer.Allocating = .init(a);
    try record(&raw.writer, p);
    try raw.writer.writeAll("{");
    const d = try Data.analyze(a, raw.written(), .{});
    try t.expectError(error.InvalidRecord, d.enforce(false));
    try tmp.dir.writeFile(io, .{ .sub_path = "input", .data = raw.written() });
    const input = try tmp.dir.realPathFileAlloc(io, "input", a);
    const output = try std.mem.concat(a, u8, &.{ input, ".html" });
    try t.expectError(error.InvalidArgument, run(io, t.allocator, &.{ input, "--html", input }));
    try run(io, t.allocator, &.{ input, "--html", output });
    const page = try Io.Dir.cwd().readFileAlloc(io, output, a, .limited(1 << 20));
    try t.expect(std.mem.indexOf(u8, page, p.workload) == null);
    try t.expect(std.mem.indexOf(u8, page, "&lt;script&gt;alert(&#39;oops&#39;)&amp;&lt;/script&gt;") != null);
    try t.expect(std.mem.indexOf(u8, page, "Malformed record on line 2") != null);
    try t.expect(std.mem.indexOf(u8, page, "</html>") != null);
}

test "invalid CLI thresholds and malformed or empty input never pass" {
    try t.expectError(error.InvalidArgument, check(t.io, t.allocator, &.{}));
    try t.expectError(error.InvalidArgument, Limits.parse(&.{"--other"}));
    for ([_]Text{ "-0.4", "0", "NaN", "inf", "oops" }) |v| {
        try t.expectError(error.InvalidArgument, Limits.parse(&.{ "--max-p99-ratio", v }));
    }
    const config = try Limits.parse(&.{ "--strict", "--min-rps-ratio", "0.9", "--max-p99-ratio", "1.2", "--max-cpu-ratio", "1.3" });
    try t.expect(config.strict and config.rps == 0.9 and config.p99 == 1.2 and config.cpu.? == 1.3);
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    try t.expectError(error.EmptyInput, Data.analyze(arena.allocator(), " \r\n", .{}));
    for ([_]Text{ "{", "[]", "{}", "{\"record_type\":\"phase\"}" }) |malformed| {
        try t.expectError(error.InvalidRecord, Data.analyze(arena.allocator(), malformed, .{}));
    }
}

test "startup requires complete launch timings, exact bodies and both fresh connections" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var p = good_phase;
    const n = startup.min_samples;
    const timing = common.LatencySummary{ .p50 = 10, .p95 = 30, .p99 = 40, .max = 55, .count = n };
    p.workload = startup.first;
    p.connection_limit = 65536;
    p.startup = .{
        .samples = n,
        .connection_refusals = 1,
        .launch_to_connect_us = timing,
        .launch_to_response_us = timing,
    };
    p.elapsed_ms = 5;
    p.clients = 1;
    p.successes = n;
    p.scheduled_requests = n;
    p.bytes = n * startup.body.len;
    p.latency_us = .{ .p50 = 5, .p99 = 23, .count = n };
    try t.expect(p.healthy());
    var broken = p;
    broken.bytes = p.bytes.? - 1;
    try t.expect(!broken.healthy());
    broken = p;
    broken.reused_requests = 1;
    try t.expect(!broken.healthy());
    broken = p;
    broken.startup.?.launch_to_response_us.count -= 1;
    try t.expect(!broken.healthy());
    broken = p;
    broken.startup = null;
    try t.expect(!broken.healthy());

    var input: Writer.Allocating = .init(a);
    try record(&input.writer, p);
    try t.expectError(error.MissingPairs, (try Data.analyze(a, input.written(), .{})).enforce(false));
    p.workload = startup.followup;
    try record(&input.writer, p);
    const data = try Data.analyze(a, input.written(), .{});
    try data.enforce(true);
    var html: Writer.Allocating = .init(a);
    try renderPhases(&html.writer, &data, false);
    try t.expectEqual(2, std.mem.count(u8, html.written(), "connection limit 65536"));
}

test "minimum sample and pair counts cannot promote an undersampled run" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input = try fixture(a, good_summary);
    const pairs = try Data.analyze(a, input, try Limits.parse(&.{ "--min-pairs", "6" }));
    try t.expectEqualStrings("Too few paired measurements", pairs.comparisons.items[0].reason);
    const samples = try Data.analyze(a, input, try Limits.parse(&.{ "--min-p99-samples", "101" }));
    try t.expectEqualStrings("Too few p99 observations", samples.comparisons.items[0].reason);
    try t.expectError(error.InvalidArgument, Limits.parse(&.{ "--min-pairs", "1" }));
    try t.expectError(error.InvalidArgument, Limits.parse(&.{ "--min-p99-samples", "0" }));

    var p = good_phase;
    p.workload = "idle_probe";
    p.idle_peers = 8;
    p.idle_wait_ms = 25;
    p.idle_rounds = 32;
    p.reused_requests = 256;
    p.successes = 264;
    p.latency_us.count = 256;
    try t.expect(p.healthy());
    p.latency_us.count = 264;
    try t.expect(!p.healthy());
    p.latency_us.count = 256;
    p.idle_rounds = 31;
    try t.expect(!p.healthy());
}

test "release thresholds apply only to matching httpz scenarios and preserve tighter caps" {
    const limits = try Limits.parse(&.{"--release-goals"});
    var s = good_summary;
    s.workload = "active_json";
    try t.expectEqualDeep(limits, limits.forSummary(s, 8));
    s.baseline_build = "httpz";
    try t.expectEqual(1.5, limits.forSummary(s, 8).rps);
    try t.expectEqual(0.8, limits.forSummary(s, 8).cpu.?);
    try t.expectEqual(1.05, limits.forSummary(s, 128).p99);
    try t.expectEqualDeep(limits, limits.forSummary(s, 64));
    s.workload = "traffic_70_20_5_5";
    try t.expectEqual(1.6, limits.forSummary(s, 8).rps);
    try t.expectEqual(0.75, limits.forSummary(s, 8).cpu.?);
    const tighter = try Limits.parse(&.{ "--release-goals", "--max-cpu-ratio", "0.7", "--min-rps-ratio", "2" });
    try t.expectEqualDeep(tighter, tighter.forSummary(s, 8));
}

test "a release gate cannot compare different active client counts" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var d: Data = .{};
    for (0..2) |pair| {
        var p = good_phase;
        p.paired_run_id = pair;
        p.clients = 128;
        try d.addPhase(a, p);
        p.build = "baseline";
        p.clients = 8;
        try d.addPhase(a, p);
    }
    var row: Comparison = .{ .data = good_summary };
    try t.expectEqual(Verdict.incomplete, try d.compare(a, &row, .{ .release_goals = true }));
    try t.expectEqualStrings("Mismatched measurement settings", row.reason);
}

test "history compares distinct revisions only under the same timed setup" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const d = try Data.analyze(a, try fixture(a, good_summary), .{});
    const row = &d.comparisons.items[0];
    var trends: Trends = .empty;
    for (d.phases.items) |*p| {
        p.revision = "old<&>";
        p.clients = 8;
        p.measurement_ms = 2000;
        p.configured_workers = 4;
    }
    try updateTrend(a, a, &trends, &d, row);
    for (d.phases.items) |*p| {
        p.revision = "new";
        p.configured_workers = 6;
    }
    try updateTrend(a, a, &trends, &d, row);
    try t.expect(row.previous == null);
    for (d.phases.items) |*p| p.configured_workers = 4;
    row.data.rps.candidate_median *= 1.25;
    try updateTrend(a, a, &trends, &d, row);
    try t.expectEqualStrings("old<&>", row.previous.?.revision);
    var out: Writer.Allocating = .init(a);
    try comparisonRows(&out.writer, &d);
    try t.expect(std.mem.indexOf(u8, out.written(), "Change vs old&lt;&amp;&gt; · rate 1.250×") != null);
    row.previous = null;
    try updateTrend(a, a, &trends, &d, row);
    try t.expect(row.previous == null);
}

test "socket timing reports use cumulative operation counts and tolerate older fixtures" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var d: Data = .{};
    const prefix = "{\"record_type\":\"metrics\",\"build\":\"candidate\",\"workload\":\"get\",\"phase\":\"measure\",\"paired_run_id\":0,\"metrics\":";
    try d.parseLine(a, prefix ++ "{\"socket_read_count\":2,\"socket_read_total_ns\":3000,\"socket_read_max_ns\":2000}}");
    try d.parseLine(a, prefix ++ "{\"requests_total\":1}}");
    try t.expectError(error.InvalidRecord, d.parseLine(a, prefix ++ "{\"handler_count\":2}}"));
    var out: Writer.Allocating = .init(a);
    try renderTimings(&out.writer, d.timings.items);
    try t.expect(std.mem.indexOf(u8, out.written(), "1.500 µs mean<small>2.000 µs max · 2 calls") != null);
}
fn histogramP99(w: *Writer, bins: *const [32]u64) !void {
    var total: u128 = 0;
    for (bins) |n| total += n;
    if (total == 0) return;
    var cumulative: u128 = 0;
    for (bins, 0..) |n, i| {
        cumulative += n;
        if (cumulative * 100 < total * 99) continue;
        if (i == 0) return w.writeAll("<small>p99 &lt;1 µs</small>");
        const low = @as(u64, 1) << @intCast(i - 1);
        if (i == bins.len - 1) return w.print("<small>p99 ≥{d} µs</small>", .{low});
        try w.print("<small>p99 {d}–&lt;{d} µs</small>", .{ low, low * 2 });
        return;
    }
}

const RateRow = struct {
    build: Text,
    rate: u64,
    n: usize,
    achieved: f64,
    scheduled: f64,
    delay: f64,
    request: f64,
    missed: u128 = 0,
    status: Text = "Complete",

    fn before(_: void, a: *const Phase, b: *const Phase) bool {
        if (!eq(a.build, b.build)) return std.mem.lessThan(u8, a.build, b.build);
        return a.offered_rps < b.offered_rps;
    }

    fn median(scratch: []f64, phases: []const *const Phase, comptime field: enum { rps, scheduled, delay, request }) f64 {
        const values = scratch[0..phases.len];
        for (values, phases) |*value, p| value.* = switch (field) {
            .rps => p.rps,
            .scheduled => @floatFromInt(p.latency_us.p99),
            .delay => if (p.schedule_delay_us) |s| @floatFromInt(s.p99) else 0,
            .request => if (p.request_latency_us) |s| @floatFromInt(s.p99) else 0,
        };
        std.mem.sort(f64, values, {}, std.sort.asc(f64));
        return (values[(values.len - 1) / 2] + values[values.len / 2]) / 2;
    }
};

fn collectRates(a: Allocator, d: *Data) !void {
    var rates: std.ArrayList(*const Phase) = .empty;
    var plan: ?Offered.Plan = null;
    var points: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (d.phases.items) |*p| {
        if (p.rate_sweep) |s| {
            if (plan != null and !std.meta.eql(plan.?, s)) d.gap = "Inconsistent rate sweep plan";
            plan = s;
        }
        if (!p.isRate()) continue;
        try points.put(a, p.offered_rps, {});
        try rates.append(a, p);
    }
    if (plan) |s| {
        if (s.points == 0 or s.targets == 0 or s.pairs == 0 or points.count() != s.points or
            d.builds.count() != s.targets or rates.items.len != s.points *| s.targets *| s.pairs)
            d.gap = "Incomplete rate sweep";
    }
    if (rates.items.len == 0) return;
    // Validate the entire grid before interpreting any p99 crossing.
    const ref = rates.items[0];
    for (rates.items) |p| {
        if (p.clients != ref.clients or p.measurement_ms != ref.measurement_ms or
            p.capacity_rps != ref.capacity_rps or !std.meta.eql(p.rate_sweep, plan))
            d.gap = "Inconsistent rate sweep settings";
    }
    std.mem.sort(*const Phase, rates.items, {}, RateRow.before);
    const scratch = try a.alloc(f64, rates.items.len);
    var start: usize = 0;
    var low: ?f64 = null;
    var blocked = false;
    while (start < rates.items.len) {
        const first = rates.items[start];
        if (start == 0 or !eq(first.build, rates.items[start - 1].build)) {
            low = null;
            blocked = false;
        }
        var end = start + 1;
        while (end < rates.items.len and eq(rates.items[end].build, first.build) and rates.items[end].offered_rps == first.offered_rps) end += 1;
        const group = rates.items[start..end];
        var row = RateRow{
            .build = first.build,
            .rate = first.offered_rps,
            .n = group.len,
            .achieved = RateRow.median(scratch, group, .rps),
            .scheduled = RateRow.median(scratch, group, .scheduled),
            .delay = RateRow.median(scratch, group, .delay),
            .request = RateRow.median(scratch, group, .request),
        };
        var failed = false;
        var limited = false;
        var sparse = group.len < 2;
        for (group) |p| {
            row.missed += p.missed_arrivals orelse 0;
            failed = failed or !p.healthy();
            limited = limited or p.saturation.limited();
            sparse = sparse or p.latency_us.count < Offered.min_p99_samples;
        }
        if (failed or limited or sparse or d.gap != null or d.invalid_line != 0) {
            row.status = if (failed) "Incomplete load" else if (limited) "Generator limited" else "Insufficient data";
            blocked = true;
        } else if (!blocked) {
            if (low == null) low = row.request;
            if (low.? > 0 and row.request >= low.? * 2) {
                row.status = "Request p99 doubled";
                blocked = true;
            }
        } else row.status = "Complete, unassessed";
        try d.rates.append(a, row);
        start = end;
    }
}

fn renderRates(w: *Writer, rows: []const RateRow) !void {
    if (rows.len == 0) return;
    try w.writeAll(
        \\<section><h2>Offered load</h2>
        \\<p>Medians across runs. Scheduled p99 includes start delay. Request p99 starts at the actual attempt.
        \\Delay can reflect generator scheduling or a busy connection. Percentiles are independent.
        \\The first doubling of request p99 relative to the lowest rate is a diagnostic, not a verdict.
        \\Detection stops at missing load, generator limits, fewer than two runs or fewer than 101 samples per run.</p>
        \\<div class="table" tabindex="0" role="region" aria-label="Offered load">
        \\<table><thead><tr><th>Build</th><th>Runs</th><th>Offered/s</th><th>Achieved/s</th><th>Scheduled p99 · µs</th>
        \\<th>Delay p99 · µs</th><th>Request p99 · µs</th><th>Missed</th><th>Observation</th></tr></thead><tbody>
    );
    for (rows) |row| {
        try w.writeAll("<tr><th scope='row'>");
        try escape(w, row.build);
        try w.print("</th><td>{d}</td><td>{d}</td><td>{d:.0}</td><td>{d:.1}</td><td>{d:.1}</td><td>{d:.1}</td><td>{d}</td><td>{s}</td></tr>", .{
            row.n, row.rate, row.achieved, row.scheduled, row.delay, row.request, row.missed, row.status,
        });
    }
    try w.writeAll("</tbody></table></div></section>");
}

test "rate sweeps separate start delay from request time and qualify a doubling" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var buf: Writer.Allocating = .init(a);
    var sample = good_phase;
    sample.workload = "rate_json";
    sample.clients = 8;
    sample.rate_sweep = .{ .points = 3, .pairs = 2, .targets = 1 };
    sample.measurement_ms = 1000;
    for ([_]u64{ 2000, 1000, 3000 }, [_]Text{ "rps_2000", "rps_1000", "rps_3000" }) |rate, label| {
        sample.phase = label;
        sample.offered_rps = rate;
        sample.successes = rate;
        sample.scheduled_requests = rate;
        sample.attempts = @intCast(rate);
        sample.missed_arrivals = 0;
        sample.rps = @floatFromInt(rate);
        sample.latency_us = .{ .p99 = 550, .count = rate };
        sample.schedule_delay_us = .{ .p99 = 500, .count = rate };
        if (rate == 3000) {
            const partial = try Data.analyze(a, buf.written(), .{});
            try t.expectEqual(Verdict.incomplete, partial.verdict());
            try t.expectEqualStrings("Insufficient data", partial.rates.items[1].status);
        }
        for (0..2) |i| {
            sample.paired_run_id = i;
            sample.request_latency_us = .{ .p99 = rate / 100 + i * (rate / 1000), .count = rate };
            try record(&buf.writer, sample);
        }
    }
    const d = try Data.analyze(a, buf.written(), .{});
    try d.enforce(false);
    try t.expectEqual(3, d.rates.items.len);
    try t.expectEqual(1000, d.rates.items[0].rate);
    try t.expectEqual(10.5, d.rates.items[0].request);
    try t.expectEqualStrings("Request p99 doubled", d.rates.items[1].status);
    try t.expectEqualStrings("Complete, unassessed", d.rates.items[2].status);
    var html: Writer.Allocating = .init(a);
    try render(&html.writer, &d);
    try t.expect(std.mem.indexOf(u8, html.written(), "Delay p99") != null);
    sample.attempts = 2999;
    try t.expect(!sample.healthy());
    sample.attempts = 3000;
    sample.missed_arrivals = 1;
    try t.expect(!sample.healthy());
    sample.missed_arrivals = 0;
    sample.schedule_delay_us.?.count -= 1;
    try t.expect(!sample.healthy());
    sample.schedule_delay_us = null;
    try t.expect(!sample.healthy());
}

test "histogram p99 uses the nearest rank, including the first and overflow buckets" {
    var out: Writer.Allocating = .init(t.allocator);
    defer out.deinit();
    var bins: [32]u64 = @splat(0);
    try histogramP99(&out.writer, &bins);
    try t.expectEqual(0, out.written().len);
    bins[0] = 99;
    bins[31] = 1;
    try histogramP99(&out.writer, &bins);
    bins[4] = 1;
    try histogramP99(&out.writer, &bins);
    bins[31] += 1;
    try histogramP99(&out.writer, &bins);
    try t.expectEqualStrings("<small>p99 &lt;1 µs</small><small>p99 8–&lt;16 µs</small><small>p99 ≥1073741824 µs</small>", out.written());
}
