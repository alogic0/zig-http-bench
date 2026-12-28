//! Sample a single HTTP route throughout a deployment. Launch each GET on its
//! own clock so that a slow response cannot hide the rest of the transition.
const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const common = @import("common.zig");
const input = @import("scenario.zig");
const transport = @import("endpoint.zig");
const runner = @import("runner.zig");

pub const help =
    \\zig-http-bench rollout --url http://HOST[:PORT][/PATH] [options]
    \\  --host HOST[:PORT]    Override HTTP Host for a virtual host or ingress
    \\  --expect-status N     Required final HTTP status (default 200)
    \\  --expect-body TEXT    Check the exact response body
    \\  --interval-ms N       Time between starts, 25..60000 (default 1000)
    \\  --duration-ms N       Sampling duration, 1..86400000 (default 60000)
    \\  --stop-file PATH      Stop when PATH appears, fail if duration runs out
    \\  --timeout-ms N        Per-request timeout, 1..60000 (default 8000)
    \\  --max-latency-ms N    Higher elapsed times are spikes (default 1000)
    \\  --max-failures N      Allowed request failures (default 0)
    \\  --max-spikes N        Allowed spikes including slow successes (default 0)
    \\Each GET uses a fresh connection. Samples flush in completion order.
    \\Exit 3 on exceeded limits, missed arrivals or an unmet stop condition.
    \\
;

const Config = struct {
    url: Text = "",
    host: ?Text = null,
    expect_status: u16 = 200,
    expect_body: ?Text = null,
    interval_ms: u32 = 1000,
    duration_ms: u32 = 60000,
    stop_file: ?Text = null,
    timeout_ms: u32 = 8000,
    max_latency_ms: u32 = 1000,
    max_failures: u32 = 0,
    max_spikes: u32 = 0,
};

fn parse(arena: Allocator, args: []const Text) !Config {
    const Flag = enum {
        url,
        host,
        @"expect-status",
        @"expect-body",
        @"interval-ms",
        @"duration-ms",
        @"stop-file",
        @"timeout-ms",
        @"max-latency-ms",
        @"max-failures",
        @"max-spikes",
    };
    var cfg = Config{};
    var seen: std.EnumSet(Flag) = .empty;
    var i: usize = 0;
    while (i < args.len) : (i += 2) {
        const key = args[i];
        if (!std.mem.startsWith(u8, key, "--")) return error.UnknownOption;
        const flag = std.meta.stringToEnum(Flag, key[2..]) orelse return error.UnknownOption;
        if (seen.contains(flag) or i + 1 == args.len) return error.InvalidArgument;
        seen.insert(flag);
        const val = args[i + 1];
        if (flag != .@"expect-body" and (val.len == 0 or std.mem.startsWith(u8, val, "--"))) return error.InvalidArgument;
        switch (flag) {
            .url => cfg.url = val,
            .host => cfg.host = val,
            .@"expect-status" => cfg.expect_status = try input.number(u16, val, error.InvalidArgument),
            .@"expect-body" => cfg.expect_body = val,
            .@"interval-ms" => cfg.interval_ms = try input.number(u32, val, error.InvalidArgument),
            .@"duration-ms" => cfg.duration_ms = try input.number(u32, val, error.InvalidArgument),
            .@"stop-file" => cfg.stop_file = val,
            .@"timeout-ms" => cfg.timeout_ms = try input.number(u32, val, error.InvalidArgument),
            .@"max-latency-ms" => cfg.max_latency_ms = try input.number(u32, val, error.InvalidArgument),
            .@"max-failures" => cfg.max_failures = try input.number(u32, val, error.InvalidArgument),
            .@"max-spikes" => cfg.max_spikes = try input.number(u32, val, error.InvalidArgument),
        }
    }
    input.validateUrl(cfg.url) catch return error.InvalidArgument;
    if (cfg.host) |host| {
        if (std.mem.findAny(u8, host, "/?#@\r\n") != null) return error.InvalidArgument;
        input.validateUrl(try arena.print("http://{s}", .{host})) catch return error.InvalidArgument;
    }
    if (cfg.expect_status < 200 or cfg.expect_status > 599 or
        cfg.interval_ms < 25 or cfg.interval_ms > 60_000 or
        cfg.duration_ms == 0 or cfg.duration_ms > 86_400_000 or
        cfg.timeout_ms == 0 or cfg.timeout_ms > 60_000 or
        cfg.max_latency_ms == 0) return error.InvalidArgument;
    return cfg;
}

pub const Sample = struct {
    record_type: Text = "rollout_sample",
    index: u32,
    started_ms: i64,
    elapsed_ms: u64,
    status: ?u16,
    ok: bool,
    spike: bool,
    failure: ?common.FailStage,
    detail: ?Text,
};

pub const Summary = struct {
    record_type: Text = "rollout_summary",
    revision: Text = @import("version.zig").version,
    zig_version: Text = @import("builtin").zig_version_string,
    interval_ms: u32,
    duration_ms: u32,
    timeout_ms: u32,
    expect_status: u16,
    max_latency_ms: u32,
    max_failures: u32,
    max_spikes: u32,
    samples: u32 = 0,
    failures: u32 = 0,
    spikes: u32 = 0,
    max_elapsed_ms: u64 = 0,
    missed_arrivals: u32 = 0,
    stop_reason: enum { duration, stop_file, deadline } = .duration,
    passed: bool = false,

    fn init(cfg: Config) Summary {
        return .{
            .interval_ms = cfg.interval_ms,
            .duration_ms = cfg.duration_ms,
            .timeout_ms = cfg.timeout_ms,
            .expect_status = cfg.expect_status,
            .max_latency_ms = cfg.max_latency_ms,
            .max_failures = cfg.max_failures,
            .max_spikes = cfg.max_spikes,
        };
    }

    fn record(self: *Summary, sample: Sample) void {
        self.samples += 1;
        if (!sample.ok) self.failures += 1;
        if (sample.spike) self.spikes += 1;
        self.max_elapsed_ms = @max(self.max_elapsed_ms, sample.elapsed_ms);
    }

    pub fn healthy(self: Summary) bool {
        return self.samples > 0 and self.stop_reason != .deadline and self.missed_arrivals == 0 and
            self.failures <= self.max_failures and self.spikes <= self.max_spikes;
    }

    /// Completion order can differ from scheduled order. Replay the gate
    /// from the observations, including early and mid-stream omissions.
    pub fn consistent(s: Summary, samples: []Sample) bool {
        if (s.interval_ms < 25 or s.interval_ms > 60_000 or s.duration_ms == 0 or s.duration_ms > 86_400_000 or
            s.timeout_ms == 0 or s.timeout_ms > 60_000 or s.expect_status < 200 or s.expect_status > 599 or
            s.max_latency_ms == 0 or s.samples != samples.len or s.passed != s.healthy()) return false;
        const scheduled = @as(u64, s.samples) + s.missed_arrivals;
        const planned = (s.duration_ms + s.interval_ms - 1) / s.interval_ms;
        if (scheduled > planned or (s.stop_reason != .stop_file and scheduled != planned)) return false;
        std.mem.sort(Sample, samples, {}, struct {
            fn before(_: void, lhs: Sample, rhs: Sample) bool {
                return lhs.index < rhs.index;
            }
        }.before);
        var counts = Summary.init(.{});
        for (samples, 0..) |sample, i| {
            if (sample.index >= scheduled or (i != 0 and sample.index == samples[i - 1].index) or
                sample.spike != (sample.elapsed_ms > s.max_latency_ms) or
                sample.ok != (sample.failure == null) or (sample.ok and sample.status != s.expect_status)) return false;
            counts.record(sample);
        }
        return counts.failures == s.failures and counts.spikes == s.spikes and counts.max_elapsed_ms == s.max_elapsed_ms;
    }
};

const Probe = struct {
    io: Io,
    gpa: Allocator,
    config: Config,
    endpoint: transport.Endpoint,
    headers: Text,
    pending: std.atomic.Value(u32) = .init(0),
    write_failed: std.atomic.Value(bool) = .init(false),
    output: common.NdjsonStdout,
    summary: Summary,

    fn fetch(p: *Probe, start: Io.Timestamp) common.RequestOutcome {
        var buf: [16 * 1024]u8 = undefined;
        const cfg = p.config;
        var conn = transport.connect(p.io, p.endpoint, &buf, cfg.timeout_ms) catch |err| return .{
            .fail_stage = if (err == error.Timeout) .timeout else .connect,
            .fail_detail = @errorName(err),
        };
        defer conn.close();
        const spent = start.durationTo(Io.Timestamp.now(p.io, .awake)).toMilliseconds();
        if (spent >= cfg.timeout_ms) return .{ .fail_stage = .timeout, .fail_detail = "connect_timeout" };
        const remaining = cfg.timeout_ms - @as(u32, @intCast(spent));
        const expected: common.ExpectedBody = if (cfg.expect_body) |body| .{ .exact = body } else .discard_any;
        return transport.send(&conn, p.headers, null, expected, cfg.expect_status, false, false, remaining, start);
    }

    fn measure(p: *Probe, index: u32) void {
        defer _ = p.pending.fetchSub(1, .monotonic);
        const started_ms = Io.Timestamp.now(p.io, .real).toMilliseconds();
        const start = Io.Timestamp.now(p.io, .awake);
        const result = p.fetch(start);
        const ns = start.durationTo(Io.Timestamp.now(p.io, .awake)).toNanoseconds();
        const elapsed: u64 = @intCast(@divTrunc(ns + std.time.ns_per_ms - 1, std.time.ns_per_ms));
        const sample = Sample{
            .index = index,
            .started_ms = started_ms,
            .elapsed_ms = elapsed,
            .status = if (result.status_code == 0) null else result.status_code,
            .ok = result.ok,
            .spike = elapsed > p.config.max_latency_ms,
            .failure = result.fail_stage,
            .detail = if (result.ok) null else result.fail_detail,
        };
        p.output.mutex.lockUncancelable(p.io);
        defer p.output.mutex.unlock(p.io);
        p.output.write(p.gpa, sample) catch {
            p.write_failed.store(true, .monotonic);
            return;
        };
        p.summary.record(sample);
    }
};

fn stopped(io: Io, file: ?Text) !bool {
    const path = file orelse return false;
    Io.Dir.cwd().access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    return true;
}

pub fn run(io: Io, gpa: Allocator, args: []const Text) !void {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const alloc = arena.allocator();
    const cfg = try parse(alloc, args);
    if (try stopped(io, cfg.stop_file)) return error.InvalidArgument;
    var target = try transport.resolve(io, alloc, cfg.url);
    if (cfg.host) |host| target.host = host;
    var probe = Probe{
        .io = io,
        .gpa = gpa,
        .config = cfg,
        .endpoint = target,
        .headers = try runner.buildHeaders(alloc, target, .{ .name = "rollout", .keep_alive = false }),
        .output = .{ .io = io },
        .summary = .init(cfg),
    };

    var group: Io.Group = .init;
    defer group.cancel(io);
    const start = Io.Timestamp.now(io, .awake);
    var next: u32 = 0;
    var signalled = false;
    while (true) {
        if (probe.write_failed.load(.monotonic)) return error.WriteFailed;
        if (try stopped(io, cfg.stop_file)) {
            signalled = true;
            break;
        }
        const age = start.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds();
        if (age >= cfg.duration_ms) break;
        const elapsed: u32 = @intCast(age);
        const due = @min(cfg.duration_ms, next * cfg.interval_ms);
        if (elapsed < due) {
            const wait = if (cfg.stop_file != null) @min(100, due - elapsed) else due - elapsed;
            try io.sleep(.fromMilliseconds(wait), .awake);
            continue;
        }
        // Skip stale slots instead of sending a catch-up burst. Limit the
        // resources used against a target that stops responding entirely.
        next = elapsed / cfg.interval_ms + 1;
        if (probe.pending.load(.monotonic) >= 64) continue;
        _ = probe.pending.fetchAdd(1, .monotonic);
        try group.concurrent(io, Probe.measure, .{ &probe, next - 1 });
    }
    try group.await(io);
    if (probe.write_failed.load(.monotonic)) return error.WriteFailed;
    var summary = probe.summary;
    const scheduled = if (signalled) next else (cfg.duration_ms + cfg.interval_ms - 1) / cfg.interval_ms;
    summary.missed_arrivals = scheduled - summary.samples;
    if (cfg.stop_file != null) summary.stop_reason = if (signalled) .stop_file else .deadline;
    summary.passed = summary.healthy();
    try probe.output.write(gpa, summary);
    if (!summary.passed) return error.Regression;
}

test "rollout budgets are inclusive and no budget forgives a skipped start" {
    const t = std.testing;
    var summary = Summary.init(.{ .duration_ms = 2000, .max_spikes = 1, .max_failures = 1 });
    var samples = [_]Sample{
        .{ .index = 0, .started_ms = 100, .elapsed_ms = 1000, .status = 200, .ok = true, .spike = false, .failure = null, .detail = null },
        .{ .index = 1, .started_ms = 1100, .elapsed_ms = 8000, .status = null, .ok = false, .spike = true, .failure = .timeout, .detail = "read_head_timeout" },
    };
    for (samples) |s| summary.record(s);
    summary.passed = summary.healthy();
    try t.expect(summary.passed and summary.consistent(&samples));
    samples[0].spike = true;
    try t.expect(!summary.consistent(&samples));
    samples[0].spike = false;
    summary.max_spikes = 0;
    try t.expect(!summary.healthy());
    try t.expect(!summary.consistent(&samples));
    summary.max_spikes = 1;
    summary.duration_ms += 1000;
    summary.missed_arrivals = 1;
    try t.expect(!summary.healthy());
    summary.passed = false;
    try t.expect(summary.consistent(&samples));
}
