const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const common = @import("common.zig");
const endpoint = @import("endpoint.zig");

pub const WorkloadSpec = struct {
    name: []const u8,
    req_headers: []const u8,
    req_body: ?[]const u8 = null,
    expected: common.ExpectedBody,
    keep_alive: bool = true,
    timeout_ms: u32 = 5000,
    slow_read_delay_ms: u32 = 0,
    // Fixture workloads have stricter reuse requirements and time fresh dials
    // only for churn. Arbitrary endpoints include every dial in request time.
    remote: ?endpoint.Endpoint = null,
    status: u16 = 200,
    is_head: bool = false,
};

// Arrival i belongs to client i % clients. Compute its time directly to avoid
// accumulating rounding error at rates that do not divide one second.
pub const Offered = struct {
    pub fn count(rate: u64, duration_ms: u64) !usize {
        if (rate == 0 or duration_ms == 0) return error.InvalidArgument;
        const n = (@as(u128, rate) * duration_ms + 999) / 1000;
        return std.math.cast(usize, n) orelse error.InvalidArgument;
    }

    pub fn share(total: usize, clients: usize, index: usize) usize {
        return total / clients + @as(usize, @intFromBool(index < total % clients));
    }

    pub fn offset(rate: u64, index: usize) i96 {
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

pub const WorkerConfig = struct {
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
    attempts: usize = 0,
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

    pub fn run(self: *WorkerConfig) void {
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

            self.attempts += 1;
            const expect_reuse = conn_opt != null;
            if (request_start == null and (self.spec.remote != null or !self.spec.keep_alive))
                request_start = Io.Timestamp.now(self.io, .awake);
            if (conn_opt == null) {
                const opening = if (self.spec.remote) |target|
                    endpoint.connect(self.io, target, rbuf, self.spec.timeout_ms)
                else
                    common.HttpConn.connect(self.io, self.port, rbuf);
                conn_opt = opening catch |err| {
                    const timed_out = err == error.Timeout or err == error.ConnectionTimedOut;
                    self.recordError(if (timed_out) .timeout else .connect, @errorName(err));
                    if (self.fixed_requests == null and (self.spec.keep_alive or self.spec.remote != null))
                        self.io.sleep(.fromMilliseconds(2), .awake) catch {};
                    continue;
                };
            }

            const conn = &conn_opt.?;
            const res = if (self.spec.remote != null) endpoint.send(
                conn,
                self.spec.req_headers,
                self.spec.req_body,
                self.spec.expected,
                self.spec.status,
                self.spec.is_head,
                expect_reuse,
                self.spec.timeout_ms,
                request_start.?,
            ) else conn.sendAndReceive(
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
                    if (self.spec.remote == null and self.spec.keep_alive and res.server_closed) {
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
