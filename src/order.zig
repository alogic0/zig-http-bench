//! Pair order and host connection state are part of the experiment.
const std = @import("std");
const Io = std.Io;
const common = @import("common.zig");

pub const Plan = [3]u8;

/// Use every permutation once per block before repeating. Pair a permutation
/// with its reverse for partial blocks so each side goes first equally often.
pub fn schedule(allocator: std.mem.Allocator, n: usize, rounds: usize, seed: u64, randomized: bool) ![]Plan {
    if (n == 0 or n > 3 or rounds == 0) return error.InvalidArgument;
    const result = try allocator.alloc(Plan, rounds);
    var rng = std.Random.DefaultPrng.init(seed);
    const forward: Plan = .{ 0, 1, 2 };
    var pos: usize = 0;
    while (pos < rounds) {
        var block: [6]Plan = undefined;
        const count: usize = if (n == 3 and randomized) 6 else 2;
        var first = forward;
        if (randomized) rng.random().shuffle(u8, first[0..n]);
        for (0..count / 2) |k| {
            block[k * 2] = first;
            block[k * 2 + 1] = first;
            std.mem.reverse(u8, block[k * 2 + 1][0..n]);
            std.mem.rotate(u8, &first, 1);
        }
        const take = @min(rounds - pos, count);
        @memcpy(result[pos..][0..take], block[0..take]);
        pos += take;
    }
    // Shuffle the complete balanced assignment so a repeating environmental
    // effect cannot always line up with the same side of a pair.
    if (randomized) rng.random().shuffle(Plan, result);
    return result;
}

pub const Observation = struct {
    baseline_first: bool,
    rps_ratio: f64,
    p99_ratio: f64,
};

pub const Effect = struct {
    first_pairs: usize = 0,
    second_pairs: usize = 0,
    rps_first: ?f64 = null,
    rps_second: ?f64 = null,
    p99_first: ?f64 = null,
    p99_second: ?f64 = null,
    sensitive: bool = false,
};

/// Compare median candidate/baseline ratios conditional on candidate order.
/// This is a diagnostic guardrail, not a statistical significance test.
pub fn inspect(gpa: std.mem.Allocator, pairs: []const Observation) !Effect {
    const values = try gpa.alloc(f64, pairs.len);
    defer gpa.free(values);
    var result = Effect{};
    for (pairs) |pair| {
        if (pair.baseline_first) result.second_pairs += 1 else result.first_pairs += 1;
    }
    if (result.first_pairs < 2 or result.second_pairs < 2) return result;
    inline for (.{ "rps", "p99" }) |metric| {
        var medians: [2]?f64 = .{ null, null };
        for (0..2) |position| {
            var len: usize = 0;
            for (pairs) |p| {
                const value = @field(p, metric ++ "_ratio");
                if (@intFromBool(p.baseline_first) == position and value > 0 and std.math.isFinite(value)) {
                    values[len] = value;
                    len += 1;
                }
            }
            if (len >= 2) medians[position] = common.medianF64(gpa, values[0..len]);
        }
        @field(result, metric ++ "_first") = medians[0];
        @field(result, metric ++ "_second") = medians[1];
        if (medians[0] != null and medians[1] != null) {
            const a = medians[0].?;
            const b = medians[1].?;
            if (@max(a, b) > @min(a, b) * 1.20) result.sensitive = true;
        }
    }
    return result;
}

fn timeWaitFile(io: Io, path: []const u8) !usize {
    const f = try Io.Dir.openFileAbsolute(io, path, .{});
    defer f.close(io);
    var buf: [16384]u8 = undefined;
    var r = f.readerStreaming(io, &buf);
    _ = (try r.interface.takeDelimiter('\n')) orelse return error.InvalidProcFile;
    var count: usize = 0;
    while (try r.interface.takeDelimiter('\n')) |line| {
        var fields = std.mem.tokenizeAny(u8, line, " \t");
        for (0..3) |_| _ = fields.next() orelse return error.InvalidProcFile;
        if (std.mem.eql(u8, fields.next() orelse return error.InvalidProcFile, "06")) count += 1;
    }
    return count;
}

pub fn timeWait(io: Io) !usize {
    const ipv4 = try timeWaitFile(io, "/proc/net/tcp");
    const ipv6 = timeWaitFile(io, "/proc/net/tcp6") catch |err| switch (err) {
        error.FileNotFound => 0,
        else => return err,
    };
    return ipv4 + ipv6;
}

pub fn settle(io: Io, limit: ?usize, timeout_ms: u32) !?usize {
    if (limit == null) return timeWait(io) catch null;
    const started = Io.Timestamp.now(io, .awake);
    while (true) {
        const pending = try timeWait(io);
        if (pending <= limit.?) return pending;
        const elapsed = started.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds();
        if (elapsed >= timeout_ms) {
            common.logStderr(io, "TIME_WAIT count {d} exceeds ceiling {d} after {d} ms\n", .{ pending, limit.?, elapsed });
            return error.SettleTimeout;
        }
        try io.sleep(.fromMilliseconds(@intCast(@min(250, timeout_ms - elapsed))), .awake);
    }
}

test "balanced, repeatable random orders survive partial blocks" {
    const t = std.testing;
    for ([_]usize{ 2, 3 }) |n| {
        const a = try schedule(t.allocator, n, 8, 42, true);
        defer t.allocator.free(a);
        const b = try schedule(t.allocator, n, 8, 42, true);
        defer t.allocator.free(b);
        try t.expectEqualSlices(Plan, a, b);
        var leads: usize = 0;
        for (a) |p| {
            const base = std.mem.indexOfScalar(u8, p[0..n], 0).?;
            const candidate = std.mem.indexOfScalar(u8, p[0..n], @intCast(n - 1)).?;
            if (candidate < base) leads += 1;
        }
        try t.expectEqual(4, leads);
    }
}

test "order effect needs replication and catches order-dependent churn" {
    const t = std.testing;
    const a = Observation{ .baseline_first = true, .rps_ratio = 1, .p99_ratio = 1 };
    const b = Observation{ .baseline_first = false, .rps_ratio = 0.5, .p99_ratio = 3 };
    try t.expect(!(try inspect(t.allocator, &.{ a, b })).sensitive);
    try t.expect((try inspect(t.allocator, &.{ a, b, a, b })).sensitive);
    var c = b;
    c.rps_ratio = 1;
    c.p99_ratio = 1.02;
    try t.expect(!(try inspect(t.allocator, &.{ a, c, a, c })).sensitive);
}
