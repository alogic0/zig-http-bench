//! Same producer and payload for all matched builds. Each fixture uses
//! its normal response framing. Keep old paths for historical replays.
const std = @import("std");
const Text = []const u8;

pub const Source = enum { fixed, mem, file, slow };

pub const Case = struct {
    name: Text,
    source: Source,
    path: Text,
    legacy: Text,
    len: usize,
    quick_n: usize,
    default_n: usize,

    pub fn route(c: Case, matched: bool, streaming: bool) Text {
        return if (matched or streaming) c.path else c.legacy;
    }
};

fn make(comptime source: Source, comptime size: usize, quick: usize, normal: usize) Case {
    const suffix = switch (size) {
        65536 => "64k",
        1048576 => "1m",
        16777216 => "16m",
        else => @compileError("unsupported download size"),
    };
    const legacy = switch (source) {
        .fixed, .mem => "/download-",
        .file => "/download-file-",
        .slow => "/download-slow-",
    } ++ suffix;
    return .{
        .name = "stream_" ++ @tagName(source) ++ "_" ++ suffix,
        .source = source,
        .path = if (source == .fixed) legacy else "/stream-" ++ @tagName(source) ++ "-" ++ suffix,
        .legacy = legacy,
        .len = size,
        .quick_n = quick,
        .default_n = normal,
    };
}

pub const cases = [_]Case{
    make(.fixed, 65536, 20, 100),
    make(.fixed, 1048576, 8, 30),
    make(.fixed, 16777216, 2, 6),
    make(.mem, 65536, 20, 100),
    make(.mem, 1048576, 8, 30),
    make(.mem, 16777216, 2, 6),
    make(.file, 65536, 15, 60),
    make(.file, 1048576, 6, 20),
    make(.file, 16777216, 2, 4),
    make(.slow, 65536, 2, 4),
    make(.slow, 1048576, 2, 3),
};

pub const Metadata = struct {
    path: Text,
    source: Source,
    payload_bytes: usize,
    duration_ms: ?u64,
    requests_per_client: ?usize,

    pub fn valid(m: Metadata, workload: Text, clients: usize, successes: u64, bytes: ?u64) bool {
        if (m.duration_ms == 0 or (m.duration_ms == null) == (m.requests_per_client == null)) return false;
        if (m.requests_per_client) |n| {
            if (@as(u128, n) * clients != successes) return false;
        }
        if (@as(u128, m.payload_bytes) * successes != (bytes orelse return false)) return false;
        for (cases) |c| {
            if (std.mem.eql(u8, workload, c.name))
                return m.source == c.source and m.payload_bytes == c.len and std.mem.eql(u8, m.path, c.path);
        }
        return false;
    }
};

test "matched downloads separate fixed buffers and stream readers at every size" {
    const t = std.testing;
    for (cases, 0..) |c, i| {
        try t.expectEqualStrings(c.route(true, false), c.route(true, true));
        for (cases[0..i]) |previous| try t.expect(!std.mem.eql(u8, previous.path, c.path));
        var m: Metadata = .{ .source = c.source, .path = c.path, .payload_bytes = c.len, .duration_ms = null, .requests_per_client = 2 };
        try t.expect(m.valid(c.name, 4, 8, c.len * 8));
        try t.expect(!m.valid(c.name, 4, 8, c.len * 8 - 1));
        if (c.source == .mem) {
            m.path = c.route(false, false);
            try t.expect(!m.valid(c.name, 4, 8, c.len * 8));
        }
    }
}
