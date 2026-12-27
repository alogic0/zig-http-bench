//! Each process supplies one genuinely first request and one later request.
//! Both measurements include the successful TCP handshake. No probe socket
//! or warmup consumes the first connection.
const std = @import("std");
const common = @import("common.zig");
const endpoint = @import("endpoint.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Summary = common.LatencySummary;
const Recorder = common.LatencyRecorder;

pub const first = "startup_first";
pub const followup = "startup_followup";
pub const body = "{\"status\":\"ok\"}";
// LatencyRecorder uses index floor(0.99 * n). At least 101 observations
// keep its p99 distinct from the maximum sample index.
pub const min_samples = 101;
pub const max_samples = 4096;

pub const Metadata = struct {
    samples: usize,
    connection_refusals: usize,
    launch_to_connect_us: Summary,
    launch_to_response_us: Summary,

    pub fn valid(m: Metadata, p: anytype) bool {
        return m.samples >= min_samples and m.samples <= max_samples and
            p.clients == 1 and p.successes == m.samples and p.bytes == m.samples * body.len and
            p.reused_requests == 0 and p.latency_us.count == m.samples and
            p.latency_us.p50 > 0 and p.latency_us.p99 >= p.latency_us.p50 and
            coherent(m.launch_to_connect_us, m.samples) and coherent(m.launch_to_response_us, m.samples) and
            m.launch_to_response_us.p50 >= m.launch_to_connect_us.p50 and
            m.launch_to_response_us.p99 >= m.launch_to_connect_us.p99;
    }

    fn coherent(s: Summary, n: usize) bool {
        return s.count == n and s.p50 > 0 and s.p50 <= s.p95 and s.p95 <= s.p99 and s.p99 <= s.max;
    }
};

pub const Series = struct {
    latency: Recorder = .{},
    ttfb: Recorder = .{},
    elapsed_ns: i96 = 0,

    fn deinit(s: *Series, gpa: Allocator) void {
        s.latency.deinit(gpa);
        s.ttfb.deinit(gpa);
    }
};

pub const Trial = struct {
    connect: Recorder = .{},
    response: Recorder = .{},
    refusals: usize = 0,
    measurements: [2]Series = @splat(.{}),
    stage: common.FailStage = .connect,

    pub fn deinit(t: *Trial, gpa: Allocator) void {
        t.connect.deinit(gpa);
        t.response.deinit(gpa);
        for (&t.measurements) |*s| s.deinit(gpa);
    }

    pub fn metadata(t: *Trial, expected: usize) Metadata {
        return .{
            .samples = expected,
            .connection_refusals = t.refusals,
            .launch_to_connect_us = t.connect.summarize(),
            .launch_to_response_us = t.response.summarize(),
        };
    }

    pub fn sample(t: *Trial, io: Io, gpa: Allocator, server: *const common.ManagedServer, request: []const u8) !void {
        const target = endpoint.Endpoint{
            .address = .{ .ip4 = .loopback(server.port) },
            .target = "/healthz",
            .host = "127.0.0.1",
        };
        var buf: [4096]u8 = undefined;
        for (&t.measurements, 0..) |*s, index| {
            t.stage = .connect;
            var started: Io.Timestamp = undefined;
            var conn = while (true) {
                started = Io.Timestamp.now(io, .awake);
                // The httpz fixture announces its port before listen(). Only
                // refusals before the very first successful dial are retryable.
                const left_ms = if (index == 0) 5000 - server.started.durationTo(started).toMilliseconds() else 5000;
                if (left_ms <= 0) return error.Timeout;
                break endpoint.connect(io, target, &buf, @intCast(left_ms)) catch |err| {
                    if (err != error.ConnectionRefused or index != 0) return err;
                    t.refusals += 1;
                    try io.sleep(.fromMicroseconds(50), .awake);
                    continue;
                };
            };
            defer conn.close();
            const connected = Io.Timestamp.now(io, .awake);
            const res = conn.sendAndReceive(request, null, .{ .exact = body }, false, 5000, started, 0);
            if (!res.ok or res.reused) {
                t.stage = res.fail_stage orelse .reuse;
                return error.InvalidStartupResponse;
            }
            const done: Io.Timestamp = .{ .nanoseconds = conn.last_done_ns };
            if (index == 0) {
                t.connect.record(gpa, @intCast(server.started.durationTo(connected).toMicroseconds()));
                t.response.record(gpa, @intCast(server.started.durationTo(done).toMicroseconds()));
            }
            s.latency.record(gpa, res.total_us);
            s.ttfb.record(gpa, res.ttfb_us);
            s.elapsed_ns += started.durationTo(done).toNanoseconds();
            if (t.connect.lost_samples or t.response.lost_samples or s.latency.lost_samples or s.ttfb.lost_samples)
                return error.OutOfMemory;
        }
    }
};
