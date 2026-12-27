//! Linux benchmark placement and measurements that can limit a comparison.
const std = @import("std");
const linux = std.os.linux;
const Text = []const u8;
const Mask = linux.cpu_set_t;

fn current() !Mask {
    var mask: Mask = undefined;
    if (linux.sched_getaffinity(0, @sizeOf(Mask), &mask) != 0) return error.AffinityUnavailable;
    return mask;
}

fn index(raw: Text) !usize {
    if (raw.len == 0) return error.InvalidArgument;
    for (raw) |ch| if (!std.ascii.isDigit(ch)) return error.InvalidArgument;
    const cpu = std.fmt.parseUnsigned(usize, raw, 10) catch return error.InvalidArgument;
    if (cpu >= @sizeOf(Mask) * 8) return error.InvalidArgument;
    return cpu;
}

fn parse(raw: Text, allowed: Mask) !Mask {
    var mask: Mask = @splat(0);
    var ranges = std.mem.splitScalar(u8, raw, ',');
    while (ranges.next()) |range| {
        var ends = std.mem.splitScalar(u8, range, '-');
        const first = try index(ends.next().?);
        const last = if (ends.next()) |s| try index(s) else first;
        if (ends.next() != null or first > last) return error.InvalidArgument;
        for (first..last + 1) |cpu| {
            const word = cpu / @bitSizeOf(usize);
            const bit = @as(usize, 1) << @intCast(cpu % @bitSizeOf(usize));
            if (allowed[word] & bit == 0) return error.CpuUnavailable;
            mask[word] |= bit;
        }
    }
    return mask;
}

fn count(mask: Mask) usize {
    var n: usize = 0;
    for (mask) |word| n += @popCount(word);
    return n;
}

fn set(mask: Mask) !void {
    try linux.sched_setaffinity(0, &mask);
    if (!std.mem.eql(usize, &(try current()), &mask)) return error.AffinityUnavailable;
}

pub const Placement = struct {
    original: Mask,
    client: Mask,
    server: Mask,
    client_count: usize,
    server_count: usize,

    pub fn init(client_list: ?Text, server_list: ?Text) !Placement {
        const available = try current();
        const client = if (client_list) |list| try parse(list, available) else available;
        const server = if (server_list) |list| try parse(list, available) else available;
        if (client_list != null) {
            errdefer set(available) catch {};
            try set(client);
        }
        return .{ .original = available, .client = client, .server = server, .client_count = count(client), .server_count = count(server) };
    }

    pub fn restore(self: *const Placement) void {
        if (!std.mem.eql(usize, &self.original, &self.client))
            set(self.original) catch @panic("could not restore CPU affinity");
    }

    /// Only the spawning thread changes masks. All new fixture threads
    /// inherit the selected CPUs, including workers started before READY.
    pub fn spawn(self: *const Placement, io: std.Io, opts: std.process.SpawnOptions) !std.process.Child {
        if (std.mem.eql(usize, &self.server, &self.client)) return std.process.spawn(io, opts);
        defer set(self.client) catch @panic("could not restore client CPU affinity");
        try set(self.server);
        return std.process.spawn(io, opts);
    }
};

pub fn timeWaitLimit(io: std.Io) ?usize {
    const f = std.Io.Dir.openFileAbsolute(io, "/proc/sys/net/ipv4/tcp_max_tw_buckets", .{}) catch return null;
    defer f.close(io);
    var buf: [64]u8 = undefined;
    var r = f.readerStreaming(io, &buf);
    const line = (r.interface.takeDelimiter('\n') catch return null) orelse return null;
    return std.fmt.parseUnsigned(usize, line, 10) catch null;
}

pub const Saturation = struct {
    time_wait: bool = false,
    client_cpu: bool = false,
    server_cpu: bool = false,

    pub fn limited(s: Saturation) bool {
        return s.time_wait or s.client_cpu;
    }

    pub fn detect(p: anytype, ceiling: ?usize, clients: usize, servers: usize) Saturation {
        const tw: ?usize = p.time_wait;
        const srv: ?u64 = p.server_cpu_us;
        return .{
            .time_wait = if (ceiling) |n| n > 0 and @as(u128, tw orelse 0) * 10 >= @as(u128, n) * 9 else false,
            .client_cpu = full(p.elapsed_ms, p.client_cpu_us, clients),
            .server_cpu = full(p.elapsed_ms, srv orelse 0, servers),
        };
    }

    fn full(ms: f64, us: u64, n: usize) bool {
        return n > 0 and ms >= 250 and @as(f64, @floatFromInt(us)) >= ms * 950 * @as(f64, @floatFromInt(n));
    }
};

test "CPU ranges respect inherited restrictions, boundaries and duplicates" {
    const t = std.testing;
    const all: Mask = @splat(std.math.maxInt(usize));
    const m = try parse("0,2-4,3,63-64,1023", all);
    try t.expectEqual(7, count(m));
    try t.expectError(error.CpuUnavailable, parse("1", m));
    for ([_]Text{ "", "2-", "-1", "3-2", "0,", "1-2-3", "one", "1024" }) |s|
        try t.expectError(error.InvalidArgument, parse(s, all));
}

test "host saturation distinguishes client bottlenecks from busy servers" {
    const t = std.testing;
    const p = .{ .time_wait = @as(usize, 90), .client_cpu_us = @as(u64, 950000), .server_cpu_us = @as(u64, 1000000), .elapsed_ms = @as(f64, 1000) };
    try t.expect(Saturation.detect(p, 100, 2, 1).time_wait);
    try t.expect(Saturation.detect(p, 101, 1, 2).client_cpu);
    const s = Saturation.detect(p, null, 2, 1);
    try t.expect(!s.limited() and s.server_cpu);
}
