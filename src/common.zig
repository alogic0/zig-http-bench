//! Shared Linux procfs instrumentation, process management, HTTP/1.1 keep-alive client,
//! latency histograms, deterministic bootstrap statistics, and NDJSON output helpers.
const std = @import("std");
const linux = std.os.linux;
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Stream = Io.net.Stream;

pub const ErrorsByStage = struct {
    connect: u64 = 0,
    write: u64 = 0,
    read_head: u64 = 0,
    status: u64 = 0,
    body: u64 = 0,
    reuse: u64 = 0,
    timeout: u64 = 0,

    pub fn total(self: ErrorsByStage) u64 {
        return self.connect + self.write + self.read_head + self.status + self.body + self.reuse + self.timeout;
    }

    pub fn add(self: *ErrorsByStage, other: ErrorsByStage) void {
        self.connect += other.connect;
        self.write += other.write;
        self.read_head += other.read_head;
        self.status += other.status;
        self.body += other.body;
        self.reuse += other.reuse;
        self.timeout += other.timeout;
    }
};

pub const LatencySummary = struct {
    p50: u64 = 0,
    p95: u64 = 0,
    p99: u64 = 0,
    max: u64 = 0,
    count: u64 = 0,
    log2_buckets: [32]u64 = @splat(0),
};

pub const LatencyRecorder = struct {
    samples: std.ArrayList(u64) = .empty,
    buckets: [32]u64 = @splat(0),
    max_us: u64 = 0,
    count: u64 = 0,
    max_stored_samples: usize = 250_000,
    lost_samples: bool = false,
    rng: std.Random.SplitMix64 = .init(0x20261226),

    pub fn deinit(self: *LatencyRecorder, gpa: Allocator) void {
        self.samples.deinit(gpa);
    }

    pub fn record(self: *LatencyRecorder, gpa: Allocator, us: u64) void {
        self.count += 1;
        if (us > self.max_us) self.max_us = us;
        const b = bucketIndex(us);
        self.buckets[b] += 1;
        if (self.samples.items.len < self.max_stored_samples) {
            self.samples.append(gpa, us) catch {
                self.lost_samples = true;
            };
        } else if (self.max_stored_samples != 0) {
            // Reservoir sampling retains observations from the whole run. A
            // circular buffer would silently measure only its final portion.
            const idx: usize = @intCast((@as(u128, self.rng.next()) * self.count) >> 64);
            if (idx < self.samples.items.len) self.samples.items[idx] = us;
        }
    }

    pub fn summarize(self: *LatencyRecorder) LatencySummary {
        if (self.count == 0) return .{};
        var out = LatencySummary{
            .max = self.max_us,
            .count = self.count,
            .log2_buckets = self.buckets,
        };
        if (self.samples.items.len > 0) {
            std.mem.sort(u64, self.samples.items, {}, std.sort.asc(u64));
            const n = self.samples.items.len;
            out.p50 = self.samples.items[n / 2];
            out.p95 = self.samples.items[@min(n - 1, n * 95 / 100)];
            out.p99 = self.samples.items[@min(n - 1, n * 99 / 100)];
        }
        return out;
    }

    pub fn bucketIndex(us: u64) usize {
        if (us == 0) return 0;
        const lz = @clz(us);
        const bit = 63 - lz;
        return @min(@as(usize, 31), @as(usize, bit) + 1);
    }
};

/// Borrow the completed workers' reservoirs until summarize returns. Sorting
/// happens after the measured interval and needs no second copy of the samples.
pub const LatencyAggregate = struct {
    sources: std.ArrayList(*LatencyRecorder) = .empty,
    count: u64 = 0,
    lost_samples: bool = false,

    pub fn deinit(self: *LatencyAggregate, gpa: Allocator) void {
        self.sources.deinit(gpa);
    }

    pub fn mergeFrom(self: *LatencyAggregate, gpa: Allocator, source: *LatencyRecorder) void {
        self.lost_samples = self.lost_samples or source.lost_samples;
        if (source.count == 0) return;
        self.count += source.count;
        if (source.samples.items.len == 0) self.lost_samples = true;
        self.sources.append(gpa, source) catch {
            self.lost_samples = true;
        };
    }

    fn order(value: u64, sample: u64) std.math.Order {
        return std.math.order(value, sample);
    }

    // Find the first value whose weighted cumulative count exceeds the
    // requested fraction. For uncapped clients this selects exactly the
    // same zero-based rank as sorting all observations together.
    fn percentile(self: *const LatencyAggregate, percent: u64, high: u64) u64 {
        // Keep fractional observations when population / sample size is
        // nonintegral. Integer addition makes client order immaterial.
        const scale: u128 = 1_000_000_000;
        const target = self.count * scale * percent / 100;
        var lo: u64 = 0;
        var hi = high;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            var cumulative: u128 = 0;
            for (self.sources.items) |source| {
                const samples = source.samples.items;
                const n = std.sort.upperBound(u64, samples, mid, order);
                if (source.count == samples.len) {
                    cumulative += n * scale;
                    continue;
                }
                const product = @as(u128, n) * source.count;
                cumulative += product / samples.len * scale + product % samples.len * scale / samples.len;
            }
            if (cumulative > target) hi = mid else lo = mid + 1;
        }
        return lo;
    }

    pub fn summarize(self: *const LatencyAggregate) LatencySummary {
        var out: LatencySummary = .{ .count = self.count };
        var highest_sample: u64 = 0;
        for (self.sources.items) |source| {
            out.max = @max(out.max, source.max_us);
            for (&out.log2_buckets, source.buckets) |*dst, n| dst.* += n;
            const samples = source.samples.items;
            if (samples.len == 0) continue;
            std.mem.sort(u64, samples, {}, std.sort.asc(u64));
            highest_sample = @max(highest_sample, samples[samples.len - 1]);
        }
        if (self.count > 0 and !self.lost_samples) {
            out.p50 = self.percentile(50, highest_sample);
            out.p95 = self.percentile(95, highest_sample);
            out.p99 = self.percentile(99, highest_sample);
        }
        return out;
    }
};

test "merged quantiles weight saturated clients by traffic, independent of merge order" {
    const t = std.testing;
    var fast: LatencyRecorder = .{ .max_stored_samples = 9 };
    defer fast.deinit(t.allocator);
    var slow: LatencyRecorder = .{ .max_stored_samples = 9 };
    defer slow.deinit(t.allocator);
    for (0..999) |_| fast.record(t.allocator, 8);
    for (0..10) |_| slow.record(t.allocator, 512);
    for ([_]bool{ false, true }) |reverse| {
        var aggregate: LatencyAggregate = .{};
        defer aggregate.deinit(t.allocator);
        aggregate.mergeFrom(t.allocator, if (reverse) &slow else &fast);
        aggregate.mergeFrom(t.allocator, if (reverse) &fast else &slow);
        const result = aggregate.summarize();
        try t.expectEqual(1009, result.count);
        try t.expectEqual(8, result.p50);
        try t.expectEqual(8, result.p95);
        try t.expectEqual(8, result.p99);
        try t.expectEqual(512, result.max);
        try t.expectEqual(10, result.log2_buckets[10]);
    }
    // Crossing the 1% boundary must move p99 even though the sample
    // contents and both reservoir sizes are unchanged.
    slow.record(t.allocator, 512);
    var more: LatencyAggregate = .{};
    defer more.deinit(t.allocator);
    more.mergeFrom(t.allocator, &fast);
    more.mergeFrom(t.allocator, &slow);
    try t.expectEqual(512, more.summarize().p99);
}

test "merged quantiles agree with all observations through ties and exact rank boundaries" {
    const t = std.testing;
    var clients: [4]LatencyRecorder = @splat(.{});
    defer for (&clients) |*c| c.deinit(t.allocator);
    var all: LatencyRecorder = .{};
    defer all.deinit(t.allocator);
    for (0..201) |i| {
        var merged: LatencyAggregate = .{};
        defer merged.deinit(t.allocator);
        for (&clients) |*c| merged.mergeFrom(t.allocator, c);
        try t.expectEqualDeep(all.summarize(), merged.summarize());
        const us = if (i == 1) std.math.maxInt(u64) else i * 13 % 31;
        all.record(t.allocator, us);
        clients[i % 3].record(t.allocator, us);
    }
}

test "lost samples cannot yield a usable aggregate" {
    const t = std.testing;
    var client: LatencyRecorder = .{};
    defer client.deinit(t.allocator);
    client.record(t.allocator, 42);
    var merged: LatencyAggregate = .{};
    defer merged.deinit(t.allocator);
    merged.mergeFrom(t.failing_allocator, &client);
    try t.expect(merged.lost_samples);
    try t.expectEqual(0, merged.summarize().p99);
    var other: LatencyAggregate = .{};
    defer other.deinit(t.allocator);
    client.lost_samples = true;
    other.mergeFrom(t.allocator, &client);
    try t.expect(other.lost_samples);
    try t.expectEqual(0, other.summarize().p99);
}

/// Linux process-wide CPU deltas. Keep the kernel units in the capture
/// so reports can distinguish tick resolution from the process CPU clock.
pub const CpuTicks = struct {
    user: u64,
    system: u64,
    per_second: u64,

    pub fn usable(self: CpuTicks) bool {
        // A single tick should account for at most 5% of the sample.
        return self.per_second != 0 and self.user +| self.system >= 20;
    }
};

const ProcTimes = struct {
    user: u64,
    system: u64,
    start: u64,

    fn parse(stat: []const u8) ?ProcTimes {
        // Field 2 (comm) can contain spaces, newlines and parentheses.
        const end = std.mem.lastIndexOfScalar(u8, stat, ')') orelse return null;
        var parts = std.mem.tokenizeAny(u8, stat[end + 1 ..], " \n");
        for (3..14) |_| _ = parts.next() orelse return null;
        const user = std.fmt.parseUnsigned(u64, parts.next() orelse return null, 10) catch return null;
        const system = std.fmt.parseUnsigned(u64, parts.next() orelse return null, 10) catch return null;
        for (16..22) |_| _ = parts.next() orelse return null;
        const start = std.fmt.parseUnsigned(u64, parts.next() orelse return null, 10) catch return null;
        return .{ .user = user, .system = system, .start = start };
    }
};

pub const ProcStat = struct {
    cpu_us: u64 = 0,
    times: ?ProcTimes = null,
    rss_kib: u64 = 0,
    peak_rss_kib: u64 = 0,
    threads: usize = 0,
    fds: usize = 0,
    alive: bool = false,

    pub fn cpuTicksSince(after: ProcStat, before: ProcStat) ?CpuTicks {
        const a = before.times orelse return null;
        const b = after.times orelse return null;
        if (a.start != b.start or b.user < a.user or b.system < a.system) return null;
        const ticks: CpuTicks = .{
            .user = b.user - a.user,
            .system = b.system - a.system,
            .per_second = clockTicksPerSecond(),
        };
        return if (ticks.usable()) ticks else null;
    }
};

fn clockTicksPerSecond() u64 {
    const getauxval = if (@import("builtin").link_libc) std.c.getauxval else linux.getauxval;
    return getauxval(std.elf.AT.CLKTCK);
}

pub fn getClkTck(_: Io) u64 {
    // Retain the historical fallback for aggregate CPU only.
    const hz = clockTicksPerSecond();
    return if (hz == 0) 100 else hz;
}

test "process CPU fields skip the whole command and exclude child CPU" {
    const t = std.testing;
    const prefix = "809 (worker) /\n(name)) S 1 2 3 4 5 6 7 8 9 10 ";
    const tail = " 99 88 -1 0 4 0 88776655 400000";
    const times = ProcTimes.parse(prefix ++ "101 233" ++ tail).?;
    try t.expectEqual(101, times.user);
    try t.expectEqual(233, times.system);
    try t.expectEqual(88776655, times.start);
    try t.expect(ProcTimes.parse("missing") == null);
    try t.expect(ProcTimes.parse(prefix ++ "101 233") == null);
    try t.expect(ProcTimes.parse(prefix ++ "101 -1" ++ tail) == null);
    try t.expect(ProcTimes.parse(prefix ++ "bad 233" ++ tail) == null);
}

test "process CPU split needs a stable process and sufficient CPU ticks" {
    const t = std.testing;
    const before: ProcStat = .{ .times = .{ .start = 4321, .user = 7, .system = 1 } };
    var after: ProcStat = .{ .times = .{ .start = 4321, .user = 12, .system = 16 } };
    const split = after.cpuTicksSince(before).?;
    try t.expectEqual(5, split.user);
    try t.expectEqual(15, split.system);
    try t.expect(split.per_second > 0);
    try t.expect(after.cpuTicksSince(.{}) == null);
    try t.expect((ProcStat{}).cpuTicksSince(before) == null);
    after.times.?.start += 1;
    try t.expect(after.cpuTicksSince(before) == null);
    after.times.?.start -= 1;
    after.times.?.system -= 1;
    try t.expect(after.cpuTicksSince(before) == null);
    after.times.?.system = 60;
    after.times.?.user = 6;
    try t.expect(after.cpuTicksSince(before) == null);
    after.times.?.system = 0;
    after.times.?.user = 60;
    try t.expect(after.cpuTicksSince(before) == null);
}

pub fn readSelfCpuUs() u64 {
    var ts: linux.timespec = undefined;
    const rc = linux.clock_gettime(.PROCESS_CPUTIME_ID, &ts);
    if (rc == 0) {
        const sec: u64 = if (ts.sec > 0) @intCast(ts.sec) else 0;
        const nsec: u64 = if (ts.nsec > 0) @intCast(ts.nsec) else 0;
        return sec * 1_000_000 + nsec / 1_000;
    }
    return 0;
}

fn readPidCpuClockUs(pid: std.posix.pid_t) ?u64 {
    // Linux POSIX CPU clock for process: MAKE_PROCESS_CPUCLOCK(pid, CPUCLOCK_SCHED=2)
    const raw: u32 = @bitCast((~@as(i32, pid) << 3) | 2);
    var ts: linux.timespec = undefined;
    const rc = linux.clock_gettime(@fromBackingInt(raw), &ts);
    if (rc != 0) return null;
    const sec: u64 = if (ts.sec > 0) @intCast(ts.sec) else 0;
    const nsec: u64 = if (ts.nsec > 0) @intCast(ts.nsec) else 0;
    return sec * 1_000_000 + nsec / 1_000;
}

fn readProcFile(io: Io, gpa: Allocator, path: []const u8, max_bytes: usize) ![]u8 {
    const f = try Io.Dir.openFileAbsolute(io, path, .{});
    defer f.close(io);
    var buf: [4096]u8 = undefined;
    var r = f.readerStreaming(io, &buf);
    return r.interface.allocRemaining(gpa, .limited(max_bytes));
}

fn parseStatusValue(text: []const u8, prefix: []const u8) ?u64 {
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        if (std.mem.startsWith(u8, line, prefix)) {
            var toks = std.mem.tokenizeAny(u8, line[prefix.len..], " \t\r");
            const tok = toks.next() orelse return null;
            return std.fmt.parseInt(u64, tok, 10) catch null;
        }
    }
    return null;
}

pub fn readProcStat(io: Io, gpa: Allocator, pid: std.posix.pid_t) ProcStat {
    var result: ProcStat = .{};
    var path_buf: [128]u8 = undefined;

    // 1. Check /proc/<pid>/stat (proves alive & provides tick CPU fallback)
    const stat_path = std.fmt.bufPrint(&path_buf, "/proc/{d}/stat", .{pid}) catch return result;
    const stat_raw = readProcFile(io, gpa, stat_path, 16 * 1024) catch return result;
    defer gpa.free(stat_raw);
    result.alive = true;

    const precise = readPidCpuClockUs(pid);
    result.times = ProcTimes.parse(stat_raw);
    if (precise) |exact_us| {
        result.cpu_us = exact_us;
    } else if (result.times) |times| {
        result.cpu_us = (times.user + times.system) * (1_000_000 / getClkTck(io));
    }

    // 2. /proc/<pid>/status -> Threads, VmHWM, VmRSS
    const status_path = std.fmt.bufPrint(&path_buf, "/proc/{d}/status", .{pid}) catch return result;
    if (readProcFile(io, gpa, status_path, 64 * 1024)) |status_raw| {
        defer gpa.free(status_raw);
        if (parseStatusValue(status_raw, "Threads:")) |v| result.threads = @intCast(v);
        if (parseStatusValue(status_raw, "VmHWM:")) |v| result.peak_rss_kib = v;
        if (parseStatusValue(status_raw, "VmRSS:")) |v| result.rss_kib = v;
    } else |_| {}

    // 3. /proc/<pid>/smaps_rollup -> exact Rss (matches Table 2 methodology)
    const smaps_path = std.fmt.bufPrint(&path_buf, "/proc/{d}/smaps_rollup", .{pid}) catch return result;
    if (readProcFile(io, gpa, smaps_path, 64 * 1024)) |smaps_raw| {
        defer gpa.free(smaps_raw);
        if (parseStatusValue(smaps_raw, "Rss:")) |v| result.rss_kib = v;
    } else |_| {}

    // 4. /proc/<pid>/fd count
    const fd_path = std.fmt.bufPrint(&path_buf, "/proc/{d}/fd", .{pid}) catch return result;
    if (Io.Dir.openDirAbsolute(io, fd_path, .{ .iterate = true })) |d| {
        var dir = d;
        defer dir.close(io);
        var it = dir.iterate();
        var count: usize = 0;
        while (it.next(io) catch null) |_| count += 1;
        result.fds = count;
    } else |_| {}

    return result;
}

pub fn countTimeWait(io: Io, gpa: Allocator) usize {
    _ = gpa;
    const f = Io.Dir.openFileAbsolute(io, "/proc/net/tcp", .{}) catch return 0;
    defer f.close(io);
    var buf: [16384]u8 = undefined;
    var r = f.readerStreaming(io, &buf);
    _ = (r.interface.takeDelimiter('\n') catch return 0) orelse return 0; // header
    var count: usize = 0;
    while (r.interface.takeDelimiter('\n') catch null) |line| {
        var toks = std.mem.tokenizeAny(u8, line, " \t");
        _ = toks.next() orelse continue; // sl:
        const local = toks.next() orelse continue;
        const remote = toks.next() orelse continue;
        const state = toks.next() orelse continue;
        if (std.mem.eql(u8, state, "06")) {
            if (std.mem.startsWith(u8, local, "0100007F:") or std.mem.startsWith(u8, remote, "0100007F:")) {
                count += 1;
            }
        }
    }
    return count;
}

pub fn isPortListening(io: Io, gpa: Allocator, port: u16) bool {
    _ = gpa;
    const f = Io.Dir.openFileAbsolute(io, "/proc/net/tcp", .{}) catch return false;
    defer f.close(io);
    var target_buf: [16]u8 = undefined;
    const target = std.fmt.bufPrint(&target_buf, "0100007F:{X:0>4}", .{port}) catch return false;
    var buf: [16384]u8 = undefined;
    var r = f.readerStreaming(io, &buf);
    _ = (r.interface.takeDelimiter('\n') catch return false) orelse return false; // header
    while (r.interface.takeDelimiter('\n') catch null) |line| {
        var toks = std.mem.tokenizeAny(u8, line, " \t");
        _ = toks.next() orelse continue;
        const local = toks.next() orelse continue;
        _ = toks.next() orelse continue;
        const state = toks.next() orelse continue;
        if (std.mem.eql(u8, state, "0A") and std.mem.eql(u8, local, target)) return true;
    }
    return false;
}

pub fn pickFreePort(io: Io) !u16 {
    const addr: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try addr.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    return listener.socket.address.getPort();
}

pub fn detectGitRevision(io: Io, gpa: Allocator) []u8 {
    const res = std.process.run(gpa, io, .{
        .argv = &.{ "git", "rev-parse", "--short", "HEAD" },
        .stdout_limit = .limited(128),
        .stderr_limit = .limited(256),
    }) catch return gpa.dupe(u8, "unknown") catch unreachable;
    defer gpa.free(res.stderr);
    defer gpa.free(res.stdout);
    const trimmed = std.mem.trim(u8, res.stdout, " \r\n\t");
    if (trimmed.len == 0) return gpa.dupe(u8, "unknown") catch unreachable;
    return gpa.dupe(u8, trimmed) catch unreachable;
}

pub const ManagedServer = struct {
    connection_limit: ?usize = null,
    idle_timeout_ms: ?u32 = null,
    child: std.process.Child,
    started: Io.Timestamp,
    pid: std.posix.pid_t,
    port: u16,
    initial_stat: ProcStat,
    drain_thread: ?std.Thread = null,
    stderr_file: ?Io.File = null,

    const DrainCtx = struct {
        io: Io,
        file: Io.File,
    };

    fn drainStderr(ctx: DrainCtx) void {
        var buf: [1024]u8 = undefined;
        var r = ctx.file.readerStreaming(ctx.io, &buf);
        var sink: [1024]u8 = undefined;
        while (true) {
            const n = r.interface.readSliceShort(&sink) catch break;
            if (n == 0) break;
        }
    }

    pub fn spawn(
        io: Io,
        gpa: Allocator,
        argv: []const []const u8,
        expected_port: ?u16,
        wait_stable_threads: bool,
    ) !ManagedServer {
        return spawnPlaced(io, gpa, argv, expected_port, wait_stable_threads, null);
    }

    // One absolute timeout covers an absent or fragmented READY line.
    fn readyPort(io: Io, file: Io.File, timeout: Io.Timeout) !u16 {
        var buf: [256]u8 = undefined;
        var used: usize = 0;
        while (used < buf.len) {
            var storage: [1]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);
            defer batch.cancel(io);
            const data = [_][]u8{buf[used..]};
            batch.addAt(0, .{ .file_read_streaming = .{ .file = file, .data = &data } });
            try batch.awaitConcurrent(io, timeout);
            const item = batch.next() orelse return error.Timeout;
            const n = item.result.file_read_streaming catch return error.ServerDidNotReportPort;
            used += n;
            const end = std.mem.indexOfScalar(u8, buf[0..used], '\n') orelse continue;
            const line = std.mem.trim(u8, buf[0..end], " \r\t");
            if (!std.mem.startsWith(u8, line, "READY ")) break;
            const port = unsignedDecimal(u16, std.mem.trim(u8, line[6..], " \t")) orelse break;
            if (port > 0) return port;
            break;
        }
        return error.ServerDidNotReportPort;
    }

    /// READY only communicates the port. Startup measurements must verify
    /// the listener with their first actual request before assuming readiness.
    pub fn spawnReady(io: Io, argv: []const []const u8, expected_port: ?u16, placement: ?*const @import("host.zig").Placement) !ManagedServer {
        const opts = std.process.SpawnOptions{ .argv = argv, .stdin = .ignore, .stdout = .ignore, .stderr = .pipe };
        const started = Io.Timestamp.now(io, .awake);
        var child = if (placement) |p| try p.spawn(io, opts) else try std.process.spawn(io, opts);
        errdefer child.kill(io);
        const pid = child.id orelse return error.MissingChildPid;
        const port = try readyPort(io, child.stderr.?, makeDeadline(io, 5000));
        if (expected_port != null and port != expected_port.?) return error.UnexpectedServerPort;
        return .{
            .child = child,
            .started = started,
            .pid = pid,
            .port = port,
            .initial_stat = .{},
            .stderr_file = child.stderr,
        };
    }

    pub fn spawnPlaced(io: Io, gpa: Allocator, argv: []const []const u8, expected_port: ?u16, wait_stable_threads: bool, placement: ?*const @import("host.zig").Placement) !ManagedServer {
        var server = try spawnReady(io, argv, expected_port, placement);
        errdefer server.stop(io);
        const pid = server.pid;
        const port = server.port;
        server.drain_thread = try std.Thread.spawn(.{}, drainStderr, .{DrainCtx{ .io = io, .file = server.stderr_file.? }});

        // Wait for kernel TCP_LISTEN state on 127.0.0.1:port WITHOUT connecting a probe socket.
        const start = Io.Timestamp.now(io, .awake);
        var listening = false;
        while (start.durationTo(Io.Timestamp.now(io, .awake)).toMilliseconds() < 10_000) {
            if (isPortListening(io, gpa, port)) {
                listening = true;
                break;
            }
            const st = readProcStat(io, gpa, pid);
            if (!st.alive) return error.ServerExitedEarly;
            try io.sleep(.fromMilliseconds(5), .awake);
        }
        if (!listening) return error.ServerListenTimeout;

        // For multi-threaded pool servers (httpz), wait briefly until thread count stabilizes
        // so the Fresh (0 peers) snapshot captures all initialized worker threads.
        if (wait_stable_threads) {
            var last_threads: usize = 0;
            var stable_hits: usize = 0;
            for (0..40) |_| {
                try io.sleep(.fromMilliseconds(25), .awake);
                const st = readProcStat(io, gpa, pid);
                if (!st.alive) return error.ServerExitedEarly;
                if (st.threads > 1 and st.threads == last_threads) {
                    stable_hits += 1;
                    if (stable_hits >= 2) break;
                } else {
                    stable_hits = 0;
                    last_threads = st.threads;
                }
            }
        } else {
            try io.sleep(.fromMilliseconds(20), .awake);
        }

        server.initial_stat = readProcStat(io, gpa, pid);
        return server;
    }

    pub fn stop(self: *ManagedServer, io: Io) void {
        self.child.kill(io);
        if (self.drain_thread) |t| {
            t.join();
            self.drain_thread = null;
        }
    }
};

// ============================================================================
// Timed HTTP/1.1 Keep-Alive Client (exact stage error attribution & reuse verification)
// ============================================================================

pub fn makeDeadline(io: Io, ms: u32) Io.Timeout {
    if (ms == 0) return .none;
    const t: Io.Timeout = .{ .duration = .{ .clock = .awake, .raw = .fromMilliseconds(ms) } };
    return t.toDeadline(io);
}

const IoOpResult = union(enum) {
    ok: usize,
    eof,
    timeout,
    err: []const u8,
};

fn timedReadRaw(io: Io, stream: Stream, buf: []u8, deadline: Io.Timeout) IoOpResult {
    var data: [1][]u8 = .{buf};
    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    batch.addAt(0, .{ .net_read = .{ .socket_handle = stream.socket.handle, .data = &data } });
    batch.awaitConcurrent(io, deadline) catch |err| switch (err) {
        error.Timeout => return .timeout,
        else => return .{ .err = @errorName(err) },
    };
    const item = batch.next() orelse return .timeout;
    const read_res = item.result.net_read catch |err| return .{ .err = @errorName(err) };
    if (read_res.data_len == 0) return .eof;
    return .{ .ok = read_res.data_len };
}

fn timedWrite2(io: Io, stream: Stream, head: []const u8, body: []const u8, deadline: Io.Timeout) IoOpResult {
    var h = head;
    var b = body;
    var total_written: usize = 0;
    while (h.len > 0 or b.len > 0) {
        var storage: [1]Io.Operation.Storage = undefined;
        var batch: Io.Batch = .init(&storage);
        defer batch.cancel(io);
        const slices: [1][]const u8 = .{b};
        batch.addAt(0, .{ .net_write = .{
            .socket_handle = stream.socket.handle,
            .header = h,
            .data = &slices,
            .splat = 1,
        } });
        batch.awaitConcurrent(io, deadline) catch |err| switch (err) {
            error.Timeout => return .timeout,
            else => return .{ .err = @errorName(err) },
        };
        const item = batch.next() orelse return .timeout;
        const n = item.result.net_write catch |err| return .{ .err = @errorName(err) };
        if (n == 0) return .eof;
        total_written += n;
        if (n < h.len) {
            h = h[n..];
        } else {
            const rem = n - h.len;
            h = &.{};
            b = b[@min(rem, b.len)..];
        }
    }
    return .{ .ok = total_written };
}

fn timedWriteAll(io: Io, stream: Stream, bytes: []const u8, deadline: Io.Timeout) IoOpResult {
    return timedWrite2(io, stream, bytes, &.{}, deadline);
}

pub const ExpectedBody = union(enum) {
    exact: []const u8,
    repeat_byte: struct { byte: u8, len: usize },
    any_capture: []u8,
    discard_any,
};

pub const FailStage = enum { connect, write, read_head, status, body, reuse, timeout };

pub const RequestOutcome = struct {
    ok: bool = false,
    status_code: u16 = 0,
    bytes: u64 = 0,
    captured_len: usize = 0,
    ttfb_us: u64 = 0,
    total_us: u64 = 0,
    server_closed: bool = false,
    reused: bool = false,
    fail_stage: ?FailStage = null,
    fail_detail: []const u8 = "",

    fn failure(out: RequestOutcome, stage: FailStage, detail: []const u8) RequestOutcome {
        var result = out;
        result.fail_stage = stage;
        result.fail_detail = detail;
        return result;
    }
};

fn validFieldName(name: []const u8) bool {
    if (name.len == 0) return false;
    for (name) |c| {
        if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, "!#$%&'*+-.^_`|~", c) == null) return false;
    }
    return true;
}

fn unsignedDecimal(comptime T: type, digits: []const u8) ?T {
    for (digits) |c| if (!std.ascii.isDigit(c)) return null;
    return std.fmt.parseUnsigned(T, digits, 10) catch null;
}

pub const HttpConn = struct {
    io: Io,
    stream: Stream,
    rbuf: []u8,
    seek: usize = 0,
    end: usize = 0,
    requests_completed: u64 = 0,
    last_done_ns: i96 = 0,
    closed: bool = false,

    pub fn connect(io: Io, port: u16, rbuf: []u8) !HttpConn {
        const addr: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
        const stream = try addr.connect(io, .{ .mode = .stream });
        return fromStream(io, stream, rbuf);
    }

    pub fn fromStream(io: Io, stream: Stream, rbuf: []u8) HttpConn {
        const one: c_int = 1;
        _ = linux.setsockopt(
            stream.socket.handle,
            linux.IPPROTO.TCP,
            linux.TCP.NODELAY,
            std.mem.asBytes(&one).ptr,
            @sizeOf(c_int),
        );
        return .{
            .io = io,
            .stream = stream,
            .rbuf = rbuf,
        };
    }

    pub fn close(self: *HttpConn) void {
        if (!self.closed) {
            self.stream.close(self.io);
            self.closed = true;
        }
    }

    fn buffered(self: *const HttpConn) []const u8 {
        return self.rbuf[self.seek..self.end];
    }

    fn compact(self: *HttpConn) void {
        if (self.seek == 0) return;
        const len = self.end - self.seek;
        if (len > 0) std.mem.copyForwards(u8, self.rbuf[0..len], self.rbuf[self.seek..self.end]);
        self.seek = 0;
        self.end = len;
    }

    fn fillMore(self: *HttpConn, deadline: Io.Timeout) IoOpResult {
        if (deadline.toDurationFromNow(self.io)) |left| {
            if (left.raw.nanoseconds <= 0) return .timeout;
        }
        if (self.end == self.rbuf.len) {
            self.compact();
            if (self.end == self.rbuf.len) return .{ .err = "ReadBufferFull" };
        }
        const res = timedReadRaw(self.io, self.stream, self.rbuf[self.end..], deadline);
        switch (res) {
            .ok => |n| {
                self.end += n;
                return .{ .ok = n };
            },
            else => return res,
        }
    }

    fn readLine(self: *HttpConn, deadline: Io.Timeout) union(enum) { line: []const u8, eof, timeout, err: []const u8 } {
        while (true) {
            if (std.mem.indexOfScalar(u8, self.rbuf[self.seek..self.end], '\n')) |rel| {
                const start = self.seek;
                self.seek += rel + 1;
                if (rel == 0 or self.rbuf[self.seek - 2] != '\r') return .{ .err = "MissingCRLF" };
                return .{ .line = self.rbuf[start .. self.seek - 2] };
            }
            if (self.end == self.rbuf.len) {
                self.compact();
                if (self.end == self.rbuf.len) return .{ .err = "LineTooLong" };
            }
            switch (self.fillMore(deadline)) {
                .ok => {},
                .eof => return .eof,
                .timeout => return .timeout,
                .err => |e| return .{ .err = e },
            }
        }
    }

    pub fn sendAndReceive(
        self: *HttpConn,
        req_headers: []const u8,
        req_body: ?[]const u8,
        expected: ExpectedBody,
        expect_reuse: bool,
        timeout_ms: u32,
        start_ts_override: ?Io.Timestamp,
        slow_read_delay_ms: u32,
    ) RequestOutcome {
        return self.sendExpected(req_headers, req_body, expected, expect_reuse, timeout_ms, start_ts_override, slow_read_delay_ms, 200, false);
    }

    pub fn sendExpected(
        self: *HttpConn,
        req_headers: []const u8,
        req_body: ?[]const u8,
        expected: ExpectedBody,
        expect_reuse: bool,
        timeout_ms: u32,
        start_ts_override: ?Io.Timestamp,
        slow_read_delay_ms: u32,
        expected_status: u16,
        is_head: bool,
    ) RequestOutcome {
        var out: RequestOutcome = .{
            .reused = self.requests_completed > 0,
        };
        const t0 = start_ts_override orelse Io.Timestamp.now(self.io, .awake);
        const deadline = makeDeadline(self.io, timeout_ms);

        // Write headers + optional body in one vectored writev loop.
        const body_slice = req_body orelse &.{};
        if (req_headers.len > 0 or body_slice.len > 0) {
            switch (timedWrite2(self.io, self.stream, req_headers, body_slice, deadline)) {
                .ok => {},
                .timeout => {
                    out.fail_stage = .timeout;
                    out.fail_detail = "write_timeout";
                    return out;
                },
                .eof => {
                    out.fail_stage = if (expect_reuse) .reuse else .write;
                    out.fail_detail = "write_eof";
                    return out;
                },
                .err => |e| {
                    out.fail_stage = if (expect_reuse) .reuse else .write;
                    out.fail_detail = e;
                    return out;
                },
            }
        }

        // The status line may span reads. Time the first bytes, even when
        // they belong to an interim response.
        if (self.seek == self.end) switch (self.fillMore(deadline)) {
            .ok => {},
            .timeout => return out.failure(.timeout, "read_head_timeout"),
            .eof => return out.failure(if (expect_reuse) .reuse else .read_head, "read_head_eof"),
            .err => |e| return out.failure(if (expect_reuse) .reuse else .read_head, e),
        };
        const t_first = Io.Timestamp.now(self.io, .awake);
        out.ttfb_us = @intCast(@max(0, t0.durationTo(t_first).toMicroseconds()));

        // Interim responses have no body and do not finish the request.
        var content_length: ?usize = null;
        var chunked = false;
        var interim: usize = 0;
        while (true) : (interim += 1) {
            if (interim > 16) return out.failure(.read_head, "too_many_interim_responses");
            const status_line = switch (self.readLine(deadline)) {
                .line => |line| line,
                .timeout => return out.failure(.timeout, "read_head_timeout"),
                .eof => return out.failure(.read_head, "read_head_eof"),
                .err => |e| return out.failure(.read_head, e),
            };
            if (status_line.len < 12 or !std.mem.startsWith(u8, status_line, "HTTP/1.") or
                (status_line[7] != '0' and status_line[7] != '1') or status_line[8] != ' ' or
                (status_line.len > 12 and status_line[12] != ' ')) return out.failure(.read_head, "invalid_status_line");
            const code = unsignedDecimal(u16, status_line[9..12]) orelse return out.failure(.read_head, "invalid_status_code");
            if (code < 100 or code > 599) return out.failure(.read_head, "invalid_status_code");
            out.status_code = code;
            const is_http10 = status_line[7] == '0';

            content_length = null;
            chunked = false;
            var conn_close = false;
            var conn_keepalive = false;
            while (true) {
                const line = switch (self.readLine(deadline)) {
                    .line => |l| l,
                    .timeout => return out.failure(.timeout, "read_headers_timeout"),
                    .eof, .err => return out.failure(.read_head, "read_headers_err"),
                };
                if (line.len == 0) break;
                const colon = std.mem.indexOfScalar(u8, line, ':') orelse return out.failure(.read_head, "invalid_header");
                const name = line[0..colon];
                if (!validFieldName(name)) return out.failure(.read_head, "invalid_header_name");
                const val = std.mem.trim(u8, line[colon + 1 ..], " \t");
                for (val) |c| if ((c < 32 and c != '\t') or c == 127) return out.failure(.read_head, "invalid_header_value");
                if (std.ascii.eqlIgnoreCase(name, "content-length")) {
                    const length = unsignedDecimal(usize, val) orelse return out.failure(.read_head, "invalid_content_length");
                    if (content_length != null and content_length.? != length) return out.failure(.read_head, "conflicting_content_length");
                    content_length = length;
                } else if (std.ascii.eqlIgnoreCase(name, "transfer-encoding")) {
                    if (chunked or !std.ascii.eqlIgnoreCase(val, "chunked")) return out.failure(.read_head, "unsupported_transfer_encoding");
                    chunked = true;
                } else if (std.ascii.eqlIgnoreCase(name, "connection")) {
                    var tokens = std.mem.tokenizeAny(u8, val, ", \t");
                    while (tokens.next()) |token| {
                        if (std.ascii.eqlIgnoreCase(token, "close")) conn_close = true;
                        if (std.ascii.eqlIgnoreCase(token, "keep-alive")) conn_keepalive = true;
                    }
                }
            }
            if (chunked and content_length != null) return out.failure(.read_head, "ambiguous_body_length");
            if (code == 101) return out.failure(.status, "unexpected_upgrade");
            if (code >= 200) {
                out.server_closed = conn_close or (is_http10 and !conn_keepalive);
                break;
            }
        }
        const code = out.status_code;
        if (is_head or code == 204 or code == 304 or (code == 205 and !chunked and content_length == null)) {
            // Content-Length can describe the representation of a GET even
            // though the wire message ends immediately after the headers.
            chunked = false;
            content_length = 0;
        }
        if (!chunked and content_length == null) out.server_closed = true;

        // Read & verify body.
        var body_mismatch = false;
        var received: usize = 0;

        const consumeChunk = struct {
            fn check(exp: ExpectedBody, offset: usize, chunk: []const u8, captured: *usize) bool {
                switch (exp) {
                    .exact => |slice| {
                        if (offset + chunk.len > slice.len) return false;
                        return std.mem.eql(u8, slice[offset .. offset + chunk.len], chunk);
                    },
                    .repeat_byte => |rep| {
                        if (offset + chunk.len > rep.len) return false;
                        return std.mem.allEqual(u8, chunk, rep.byte);
                    },
                    .any_capture => |dst| {
                        const room = dst.len -| captured.*;
                        const copy_n = @min(room, chunk.len);
                        if (copy_n > 0) {
                            @memcpy(dst[captured.* .. captured.* + copy_n], chunk[0..copy_n]);
                            captured.* += copy_n;
                        }
                        return true;
                    },
                    .discard_any => return true,
                }
            }
        }.check;

        if (chunked) {
            while (true) {
                const sz_line = switch (self.readLine(deadline)) {
                    .line => |l| l,
                    .timeout => {
                        out.fail_stage = .timeout;
                        out.fail_detail = "chunk_size_timeout";
                        return out;
                    },
                    .eof, .err => {
                        out.fail_stage = .body;
                        out.fail_detail = "chunk_size_eof";
                        return out;
                    },
                };
                const sz_part = std.mem.trimEnd(u8, sz_line[0 .. std.mem.indexOfScalar(u8, sz_line, ';') orelse sz_line.len], " \t");
                for (sz_part) |c| if (!std.ascii.isHex(c)) return out.failure(.body, "invalid_chunk_size");
                const chunk_len = std.fmt.parseUnsigned(usize, sz_part, 16) catch {
                    out.fail_stage = .body;
                    out.fail_detail = "invalid_chunk_size";
                    return out;
                };
                if (chunk_len == 0) {
                    // Consume trailing CRLF / trailers until blank line.
                    while (true) {
                        const tr = switch (self.readLine(deadline)) {
                            .line => |l| l,
                            .timeout => {
                                out.fail_stage = .timeout;
                                out.fail_detail = "chunk_trailer_timeout";
                                return out;
                            },
                            .eof, .err => {
                                out.fail_stage = .body;
                                out.fail_detail = "chunk_trailer_eof";
                                return out;
                            },
                        };
                        if (tr.len == 0) break;
                        const colon = std.mem.indexOfScalar(u8, tr, ':') orelse return out.failure(.body, "invalid_trailer");
                        if (!validFieldName(tr[0..colon])) return out.failure(.body, "invalid_trailer");
                    }
                    break;
                }
                var rem = chunk_len;
                while (rem > 0) {
                    if (self.seek == self.end) {
                        switch (self.fillMore(deadline)) {
                            .ok => {},
                            .timeout => {
                                out.fail_stage = .timeout;
                                out.fail_detail = "chunk_data_timeout";
                                return out;
                            },
                            .eof, .err => {
                                out.fail_stage = .body;
                                out.fail_detail = "chunk_data_eof";
                                return out;
                            },
                        }
                    }
                    const avail = @min(rem, self.end - self.seek);
                    const slice = self.rbuf[self.seek .. self.seek + avail];
                    if (code == expected_status and !consumeChunk(expected, received, slice, &out.captured_len)) {
                        body_mismatch = true;
                    }
                    self.seek += avail;
                    received += avail;
                    rem -= avail;
                    if (slow_read_delay_ms > 0) {
                        self.io.sleep(.fromMilliseconds(slow_read_delay_ms), .awake) catch {};
                    }
                }
                // Consume CRLF after chunk payload.
                var crlf_rem: usize = 2;
                while (crlf_rem > 0) {
                    if (self.seek == self.end) {
                        switch (self.fillMore(deadline)) {
                            .ok => {},
                            .timeout => {
                                out.fail_stage = .timeout;
                                out.fail_detail = "chunk_crlf_timeout";
                                return out;
                            },
                            .eof, .err => {
                                out.fail_stage = .body;
                                out.fail_detail = "chunk_crlf_eof";
                                return out;
                            },
                        }
                    }
                    const take = @min(crlf_rem, self.end - self.seek);
                    if (!std.mem.eql(u8, self.buffered()[0..take], "\r\n"[2 - crlf_rem ..][0..take])) {
                        return out.failure(.body, "invalid_chunk_crlf");
                    }
                    self.seek += take;
                    crlf_rem -= take;
                }
            }
        } else if (content_length) |cl| {
            var rem = cl;
            while (rem > 0) {
                if (self.seek == self.end) {
                    switch (self.fillMore(deadline)) {
                        .ok => {},
                        .timeout => {
                            out.fail_stage = .timeout;
                            out.fail_detail = "body_read_timeout";
                            return out;
                        },
                        .eof, .err => {
                            out.fail_stage = .body;
                            out.fail_detail = "body_read_eof";
                            return out;
                        },
                    }
                }
                const avail = @min(rem, self.end - self.seek);
                const slice = self.rbuf[self.seek .. self.seek + avail];
                if (code == expected_status and !consumeChunk(expected, received, slice, &out.captured_len)) {
                    body_mismatch = true;
                }
                self.seek += avail;
                received += avail;
                rem -= avail;
                if (slow_read_delay_ms > 0 and rem > 0) {
                    self.io.sleep(.fromMilliseconds(slow_read_delay_ms), .awake) catch {};
                }
            }
        } else {
            // Read until EOF.
            while (true) {
                if (self.seek == self.end) {
                    switch (self.fillMore(deadline)) {
                        .ok => {},
                        .eof => break,
                        .timeout => {
                            out.fail_stage = .timeout;
                            out.fail_detail = "body_eof_timeout";
                            return out;
                        },
                        .err => {
                            out.fail_stage = .body;
                            out.fail_detail = "body_eof_err";
                            return out;
                        },
                    }
                }
                const avail = self.end - self.seek;
                const slice = self.rbuf[self.seek .. self.seek + avail];
                if (code == expected_status and !consumeChunk(expected, received, slice, &out.captured_len)) {
                    body_mismatch = true;
                }
                self.seek += avail;
                received += avail;
            }
        }

        const t1 = Io.Timestamp.now(self.io, .awake);
        const total_i = t0.durationTo(t1).toMicroseconds();
        out.total_us = if (total_i > 0) @intCast(total_i) else 0;
        out.bytes = received;
        self.last_done_ns = t1.nanoseconds;

        if (code != expected_status) {
            out.fail_stage = .status;
            out.fail_detail = if (expected_status == 200) "non_200_status" else "unexpected_status";
            return out;
        }
        const expected_len: ?usize = switch (expected) {
            .exact => |s| s.len,
            .repeat_byte => |r| r.len,
            .any_capture, .discard_any => null,
        };
        if (body_mismatch or (expected_len != null and received != expected_len.?) or (code == 205 and received != 0)) {
            out.fail_stage = .body;
            out.fail_detail = "body_mismatch";
            return out;
        }

        self.requests_completed += 1;
        out.ok = true;
        return out;
    }

    pub fn sendSlowUpload(
        self: *HttpConn,
        req_headers: []const u8,
        body: []const u8,
        chunk_size: usize,
        delay_ms: u32,
        expected: ExpectedBody,
        timeout_ms: u32,
    ) RequestOutcome {
        const t0 = Io.Timestamp.now(self.io, .awake);
        const deadline = makeDeadline(self.io, timeout_ms);
        switch (timedWriteAll(self.io, self.stream, req_headers, deadline)) {
            .ok => {},
            .timeout => return .{ .fail_stage = .timeout, .fail_detail = "slow_upload_head_timeout" },
            .eof, .err => return .{ .fail_stage = .write, .fail_detail = "slow_upload_head_err" },
        }
        var sent: usize = 0;
        while (sent < body.len) {
            const n = @min(chunk_size, body.len - sent);
            switch (timedWriteAll(self.io, self.stream, body[sent .. sent + n], deadline)) {
                .ok => {},
                .timeout => return .{ .fail_stage = .timeout, .fail_detail = "slow_upload_body_timeout" },
                .eof, .err => return .{ .fail_stage = .write, .fail_detail = "slow_upload_body_err" },
            }
            sent += n;
            if (sent < body.len and delay_ms > 0) {
                self.io.sleep(.fromMilliseconds(delay_ms), .awake) catch {};
            }
        }
        return self.sendAndReceive("", null, expected, false, timeout_ms, t0, 0);
    }

    pub fn verifyForcedCloseEof(self: *HttpConn, timeout_ms: u32) bool {
        if (self.seek < self.end) return false;
        const deadline = makeDeadline(self.io, timeout_ms);
        return switch (self.fillMore(deadline)) {
            .eof => true,
            else => false,
        };
    }

    pub fn upgradeAndEcho(self: *HttpConn, pings: usize, delay_ms: u32, timeout_ms: u32) !void {
        const deadline = makeDeadline(self.io, timeout_ms);
        const req = "GET /upgrade HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n";
        switch (timedWriteAll(self.io, self.stream, req, deadline)) {
            .ok => {},
            else => return error.UpgradeWriteFailed,
        }
        // Read 101 response headers.
        const status = switch (self.readLine(deadline)) {
            .line => |l| l,
            else => return error.UpgradeReadFailed,
        };
        if (!std.mem.startsWith(u8, status, "HTTP/1.1 101 ")) return error.UpgradeBadStatus;
        while (true) {
            const h = switch (self.readLine(deadline)) {
                .line => |l| l,
                else => return error.UpgradeReadFailed,
            };
            if (std.mem.trimEnd(u8, h, "\r\n").len == 0) break;
        }
        // Exchange ping frames.
        for (0..pings) |i| {
            var msg_buf: [32]u8 = undefined;
            const msg = std.fmt.bufPrint(&msg_buf, "ping-{d:0>4}\n", .{i}) catch unreachable;
            const ping_dl = makeDeadline(self.io, timeout_ms);
            switch (timedWriteAll(self.io, self.stream, msg, ping_dl)) {
                .ok => {},
                else => return error.UpgradePingWriteFailed,
            }
            var got: [32]u8 = undefined;
            var got_len: usize = 0;
            while (got_len < msg.len) {
                if (self.seek == self.end) {
                    switch (self.fillMore(ping_dl)) {
                        .ok => {},
                        else => return error.UpgradePingReadFailed,
                    }
                }
                const n = @min(msg.len - got_len, self.end - self.seek);
                @memcpy(got[got_len .. got_len + n], self.rbuf[self.seek .. self.seek + n]);
                self.seek += n;
                got_len += n;
            }
            if (!std.mem.eql(u8, got[0..msg.len], msg)) return error.UpgradeEchoMismatch;
            if (delay_ms > 0 and i + 1 < pings) {
                self.io.sleep(.fromMilliseconds(delay_ms), .awake) catch {};
            }
        }
    }
};

// ============================================================================
// Deterministic Paired Bootstrap Statistics
// ============================================================================

pub const RatioStats = struct {
    pairs: usize = 0,
    baseline_median: f64 = 0,
    baseline_min: f64 = 0,
    baseline_max: f64 = 0,
    candidate_median: f64 = 0,
    candidate_min: f64 = 0,
    candidate_max: f64 = 0,
    ratio_median: f64 = 0,
    ratio_min: f64 = 0,
    ratio_max: f64 = 0,
    ci95_low: f64 = 0,
    ci95_high: f64 = 0,
    target: f64 = 1.0,
    inconclusive: bool = true,
};

pub fn medianF64(gpa: Allocator, values: []const f64) f64 {
    if (values.len == 0) return 0;
    const copy = gpa.dupe(f64, values) catch return values[0];
    defer gpa.free(copy);
    std.mem.sort(f64, copy, {}, std.sort.asc(f64));
    const n = copy.len;
    if (n % 2 == 1) return copy[n / 2];
    return (copy[n / 2 - 1] + copy[n / 2]) * 0.5;
}

pub fn minMaxF64(values: []const f64) struct { min: f64, max: f64 } {
    if (values.len == 0) return .{ .min = 0, .max = 0 };
    var mn = values[0];
    var mx = values[0];
    for (values[1..]) |v| {
        if (v < mn) mn = v;
        if (v > mx) mx = v;
    }
    return .{ .min = mn, .max = mx };
}

pub fn computePairedRatioStats(
    gpa: Allocator,
    baseline: []const f64,
    candidate: []const f64,
    target: f64,
    seed: u64,
) RatioStats {
    const n = @min(baseline.len, candidate.len);
    if (n == 0) return .{ .target = target, .inconclusive = true };

    var ratios = gpa.alloc(f64, n) catch return .{ .target = target, .inconclusive = true };
    defer gpa.free(ratios);

    var valid_count: usize = 0;
    for (0..n) |i| {
        if (baseline[i] > 0) {
            ratios[valid_count] = candidate[i] / baseline[i];
            valid_count += 1;
        }
    }
    const b_mm = minMaxF64(baseline[0..n]);
    const c_mm = minMaxF64(candidate[0..n]);
    var out = RatioStats{
        .pairs = valid_count,
        .baseline_median = medianF64(gpa, baseline[0..n]),
        .baseline_min = b_mm.min,
        .baseline_max = b_mm.max,
        .candidate_median = medianF64(gpa, candidate[0..n]),
        .candidate_min = c_mm.min,
        .candidate_max = c_mm.max,
        .target = target,
        .inconclusive = true,
    };
    if (valid_count == 0) return out;

    const valid_ratios = ratios[0..valid_count];
    const r_mm = minMaxF64(valid_ratios);
    out.ratio_median = medianF64(gpa, valid_ratios);
    out.ratio_min = r_mm.min;
    out.ratio_max = r_mm.max;

    if (valid_count == 1) {
        out.ci95_low = valid_ratios[0];
        out.ci95_high = valid_ratios[0];
        // A single pair cannot establish a statistically conclusive CI.
        out.inconclusive = true;
        return out;
    }

    const resamples: usize = 1000;
    var boot_medians: [resamples]f64 = undefined;
    var sample_buf = gpa.alloc(f64, valid_count) catch return out;
    defer gpa.free(sample_buf);

    var prng = std.Random.DefaultPrng.init(seed);
    const rand = prng.random();
    for (0..resamples) |b| {
        for (0..valid_count) |j| {
            const idx = rand.intRangeLessThan(usize, 0, valid_count);
            sample_buf[j] = valid_ratios[idx];
        }
        std.mem.sort(f64, sample_buf, {}, std.sort.asc(f64));
        if (valid_count % 2 == 1) {
            boot_medians[b] = sample_buf[valid_count / 2];
        } else {
            boot_medians[b] = (sample_buf[valid_count / 2 - 1] + sample_buf[valid_count / 2]) * 0.5;
        }
    }
    std.mem.sort(f64, &boot_medians, {}, std.sort.asc(f64));
    out.ci95_low = boot_medians[25]; // 2.5th percentile
    out.ci95_high = boot_medians[975]; // 97.5th percentile
    out.inconclusive = (out.ci95_low <= target and out.ci95_high >= target);
    return out;
}

// ============================================================================
// Pure NDJSON stdout & diagnostic stderr writers
// ============================================================================

pub const NdjsonStdout = struct {
    io: Io,
    mutex: Io.Mutex = .init,
    failed: bool = false,

    pub fn emit(self: *NdjsonStdout, gpa: Allocator, record: anytype) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.write(gpa, record) catch {
            self.failed = true;
        };
    }

    pub fn write(self: *NdjsonStdout, gpa: Allocator, record: anytype) !void {
        const json_line = try std.json.Stringify.valueAlloc(gpa, record, .{});
        defer gpa.free(json_line);
        var buf: [4096]u8 = undefined;
        var w = Io.File.stdout().writerStreaming(self.io, &buf);
        try w.interface.writeAll(json_line);
        try w.interface.writeAll("\n");
        try w.interface.flush();
    }
};

pub fn logStderr(io: Io, comptime fmt: []const u8, args: anytype) void {
    var buf: [4096]u8 = undefined;
    var w = Io.File.stderr().writerStreaming(io, &buf);
    w.interface.print(fmt, args) catch return;
    w.interface.flush() catch return;
}

test "a partial READY line is bounded by the original deadline" {
    const t = std.testing;
    var fds: [2]linux.fd_t = undefined;
    try t.expectEqual(0, linux.pipe2(&fds, .{ .CLOEXEC = true }));
    defer for (fds) |fd| {
        _ = linux.close(fd);
    };
    const reader = Io.File{ .handle = fds[0], .flags = .{ .nonblocking = false } };
    for ([_][]const u8{ "READY 1234\n", "READY 0\n", "READY 65536\n", "READY 123" }, 0..) |line, i| {
        try t.expectEqual(line.len, linux.write(fds[1], line.ptr, line.len));
        const announced = ManagedServer.readyPort(t.io, reader, makeDeadline(t.io, 25));
        switch (i) {
            0 => try t.expectEqual(1234, try announced),
            1, 2 => try t.expectError(error.ServerDidNotReportPort, announced),
            3 => try t.expectError(error.Timeout, announced),
            else => unreachable,
        }
    }
}
