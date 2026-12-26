//! Resolve one HTTP origin before a run. All workers dial the same address.
const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;
const common = @import("common.zig");

pub const Endpoint = struct {
    address: Io.net.IpAddress,
    /// HTTP Host, including brackets and the port if explicitly supplied.
    host: []const u8,
    /// Origin-form request target, retaining the original percent escapes.
    target: []const u8,
};

pub fn resolve(io: Io, arena: std.mem.Allocator, url: []const u8) !Endpoint {
    const scheme = "http://";
    if (!std.ascii.startsWithIgnoreCase(url, scheme)) return error.UnsupportedScheme;
    const rest = url[scheme.len..];
    const host_end = std.mem.indexOfAny(u8, rest, "/?") orelse rest.len;
    const authority = rest[0..host_end];
    const target = rest[host_end..];
    if (authority.len == 0 or std.mem.indexOfAny(u8, authority, "@#%") != null) return error.InvalidAuthority;
    // Validate the request target before attempting DNS. Never decode an
    // escape into whitespace or a delimiter when constructing the request.
    for (target, 0..) |c, i| {
        if (!std.ascii.isAlphanumeric(c) and std.mem.findScalar(u8, "-._~!$&'()*+,;=:@/?%", c) == null) return error.InvalidRequestTarget;
        if (c == '%') {
            if (target.len - i < 3 or !std.ascii.isHex(target[i + 1]) or !std.ascii.isHex(target[i + 2])) return error.InvalidRequestTarget;
            const byte = std.fmt.parseUnsigned(u8, target[i + 1 ..][0..2], 16) catch return error.InvalidRequestTarget;
            if (byte == 0 or byte == '\r' or byte == '\n') return error.InvalidRequestTarget;
        }
    }

    const ipv6 = authority[0] == '[';
    const end = if (ipv6)
        (std.mem.indexOfScalar(u8, authority, ']') orelse return error.InvalidAuthority) + 1
    else
        std.mem.indexOfScalar(u8, authority, ':') orelse authority.len;
    const hostname = authority[0..end];
    const port: u16 = if (end == authority.len) 80 else port: {
        if (authority[end] != ':' or end + 1 == authority.len) return error.InvalidPort;
        const digits = authority[end + 1 ..];
        for (digits) |c| if (!std.ascii.isDigit(c)) return error.InvalidPort;
        const n = std.fmt.parseUnsigned(u16, digits, 10) catch return error.InvalidPort;
        if (n == 0) return error.InvalidPort;
        break :port n;
    };

    const address = if (ipv6)
        Io.net.IpAddress.parseIp6(hostname[1 .. end - 1], port) catch return error.InvalidAddress
    else
        try resolveName(io, hostname, port);
    return .{
        .address = address,
        .host = try arena.dupe(u8, authority),
        .target = if (target.len == 0 or target[0] == '?') try arena.print("/{s}", .{target}) else try arena.dupe(u8, target),
    };
}

fn resolveName(io: Io, hostname: []const u8, port: u16) !Io.net.IpAddress {
    // A malformed numeric literal must not be reinterpreted as a DNS name.
    for (hostname) |c| {
        if (!std.ascii.isDigit(c) and c != '.') break;
    } else return Io.net.IpAddress.parseIp4(hostname, port) catch error.InvalidAddress;

    const name = try Io.net.HostName.init(hostname);
    var storage: [32]Io.net.HostName.LookupResult = undefined;
    var results: Io.Queue(Io.net.HostName.LookupResult) = .init(&storage);
    // Drain as the resolver runs, even for an unusually large answer set.
    var lookup = try io.concurrent(Io.net.HostName.lookup, .{ name, io, &results, Io.net.HostName.LookupOptions{ .port = port } });
    defer lookup.cancel(io) catch {};
    // Prefer IPv4 for dual-stack names to match the benchmark fixtures.
    var selected: ?Io.net.IpAddress = null;
    while (results.getOne(io)) |result| switch (result) {
        .address => |addr| {
            if (selected == null or (selected.? == .ip6 and addr == .ip4)) selected = addr;
        },
        .canonical_name => {},
    } else |err| switch (err) {
        error.Closed => try lookup.await(io),
        error.Canceled => return err,
    }
    return selected orelse error.NoAddressReturned;
}

fn connectFailure(errno: linux.E) anyerror {
    return switch (errno) {
        .CONNREFUSED => error.ConnectionRefused,
        .CONNRESET => error.ConnectionResetByPeer,
        .TIMEDOUT => error.Timeout,
        .HOSTUNREACH => error.HostUnreachable,
        .NETUNREACH => error.NetworkUnreachable,
        .ADDRNOTAVAIL => error.AddressUnavailable,
        .ACCES, .PERM => error.AccessDenied,
        .MFILE => error.ProcessFdQuotaExceeded,
        .NFILE => error.SystemFdQuotaExceeded,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        else => error.ConnectFailed,
    };
}

fn waitConnected(io: Io, fd: linux.fd_t, deadline: Io.Timeout) !void {
    var poll_fds = [_]linux.pollfd{.{ .fd = fd, .events = linux.POLL.OUT }};
    while (true) {
        try io.checkCancel();
        const ms: i32 = if (deadline.toDurationFromNow(io)) |left| blk: {
            const ns = left.raw.nanoseconds;
            if (ns <= 0) return error.Timeout;
            break :blk @intCast(@min(100, @divTrunc(ns + std.time.ns_per_ms - 1, std.time.ns_per_ms)));
        } else 100;
        const count = linux.poll(&poll_fds, 1, ms);
        switch (linux.errno(count)) {
            .SUCCESS => if (count > 0) break,
            .INTR => continue,
            else => |err| return connectFailure(err),
        }
    }

    // A writable socket can mean either success or an asynchronous error.
    var result: c_int = 0;
    var len: linux.socklen_t = @sizeOf(c_int);
    const rc = linux.getsockopt(fd, linux.SOL.SOCKET, linux.SO.ERROR, std.mem.asBytes(&result), &len);
    if (linux.errno(rc) != .SUCCESS) return error.GetSocketErrorFailed;
    if (result != 0) return connectFailure(@fromBackingInt(@intCast(result)));
}

pub fn connect(io: Io, endpoint: Endpoint, rbuf: []u8, timeout_ms: u32) !common.HttpConn {
    // Zig 0.17.1's Io.Threaded panics when IpAddress.connect is given a
    // timeout. Bound the nonblocking handshake, then restore blocking mode
    // for the shared Io.Batch transport.
    const deadline = common.makeDeadline(io, timeout_ms);
    try io.checkCancel();
    const family = Io.Threaded.posixAddressFamily(&endpoint.address);
    const socket = linux.socket(family, linux.SOCK.STREAM | linux.SOCK.CLOEXEC | linux.SOCK.NONBLOCK, 0);
    if (linux.errno(socket) != .SUCCESS) return connectFailure(linux.errno(socket));
    const fd: linux.fd_t = @intCast(socket);
    errdefer _ = linux.close(fd);
    var storage: Io.Threaded.PosixAddress = undefined;
    const len = Io.Threaded.addressToPosix(&endpoint.address, &storage);
    switch (linux.errno(linux.connect(fd, &storage, len))) {
        .SUCCESS => {},
        .INPROGRESS, .INTR => try waitConnected(io, fd, deadline),
        else => |err| return connectFailure(err),
    }
    if (linux.errno(linux.fcntl(fd, linux.F.SETFL, 0)) != .SUCCESS) return error.SetSocketFlagsFailed;
    return common.HttpConn.fromStream(io, .{ .socket = .{ .handle = fd, .address = endpoint.address } }, rbuf);
}

pub fn send(
    conn: *common.HttpConn,
    headers: []const u8,
    body: ?[]const u8,
    expected: common.ExpectedBody,
    status: u16,
    is_head: bool,
    reuse: bool,
    timeout_ms: u32,
    started: Io.Timestamp,
) common.RequestOutcome {
    return conn.sendExpected(headers, body, expected, reuse, timeout_ms, started, 0, status, is_head);
}

const t = std.testing;

test "resolve accepts literal origins, query-only targets and preserves escapes" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const v4 = try resolve(t.io, arena.allocator(), "http://127.0.0.1");
    try t.expectEqualStrings("127.0.0.1", v4.host);
    try t.expectEqualStrings("/", v4.target);
    try t.expectEqual(@as(u16, 80), v4.address.getPort());
    const v6 = try resolve(t.io, arena.allocator(), "HTTP://[::1]:8080?q=one%20two&key=%2F");
    try t.expect(v6.address == .ip6);
    try t.expectEqual(@as(u16, 8080), v6.address.getPort());
    try t.expectEqualStrings("[::1]:8080", v6.host);
    try t.expectEqualStrings("/?q=one%20two&key=%2F", v6.target);
    const escaped = try resolve(t.io, arena.allocator(), "http://127.0.0.1:80/a%2Fb?from=a/b?c");
    try t.expectEqualStrings("127.0.0.1:80", escaped.host);
    try t.expectEqualStrings("/a%2Fb?from=a/b?c", escaped.target);
}

test "reject invalid or unsafe URL components before DNS" {
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    for ([_][]const u8{
        "https://127.0.0.1",          "ftp://127.0.0.1",      "http:/127.0.0.1",           "http://",                 "http:///x",
        "http://u:p@localhost",       "http://@localhost",    "http://user%40localhost",   "http://127.0.0.1:0",      "http://127.0.0.1:+80",
        "http://127.0.0.1:65536",     "http://127.0.0.1:",    "http://[::1]tail/",         "http://[::1",             "http://::1",
        "http://[]/",                 "http://999.0.0.1/",    "http://127.0.0.1/\r\nX: y", "http://a\r\nb/",          "http://127.0.0.1/x y",
        "http://127.0.0.1/#fragment", "http://127.0.0.1/%zz", "http://127.0.0.1/%",        "http://127.0.0.1/%0d%0A", "http://127.0.0.1/<script>",
        "http://127.0.0.1/a\"b",
    }) |url| {
        if (resolve(t.io, arena.allocator(), url)) |_| return error.UnexpectedAcceptedUrl else |_| {}
    }
}

const Pair = struct {
    client: common.HttpConn,
    server: Io.net.Stream,

    fn open(buffer: []u8) !Pair {
        var listener = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(t.io, .{});
        defer listener.deinit(t.io);
        const endpoint = Endpoint{ .address = listener.socket.address, .host = "127.0.0.1", .target = "/" };
        var client = try connect(t.io, endpoint, buffer, 1000);
        errdefer client.close();
        return .{ .client = client, .server = try listener.accept(t.io) };
    }

    fn deinit(self: *Pair) void {
        self.server.close(t.io);
        self.client.close();
    }

    fn reply(self: *Pair, bytes: []const u8) !void {
        var writer = self.server.writer(t.io, &.{});
        try writer.interface.writeAll(bytes);
        try writer.interface.flush();
    }

    fn exchange(self: *Pair, status: u16, head: bool, expected: common.ExpectedBody) common.RequestOutcome {
        const headers = if (head) "HEAD / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n" else "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
        return send(&self.client, headers, null, expected, status, head, self.client.requests_completed != 0, 1000, .now(t.io, .awake));
    }
};

test "one connection handles bodyless metadata, interim heads, fixed and chunked responses" {
    var buf: [47]u8 = undefined;
    var pair = try Pair.open(&buf);
    defer pair.deinit();
    const Case = struct { wire: []const u8, status: u16, body: []const u8 = "", head: bool = false, closed: bool = false };
    for ([_]Case{
        .{ .wire = "HTTP/1.1 200 OK\r\nContent-Length: 999\r\n\r\n", .status = 200, .head = true },
        .{ .wire = "HTTP/1.1 204 No Content\r\n\r\n", .status = 204 },
        .{ .wire = "HTTP/1.1 205 Reset Content\r\n\r\n", .status = 205 },
        .{ .wire = "HTTP/1.1 205 Reset Content\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", .status = 205 },
        .{ .wire = "HTTP/1.1 304 Not Modified\r\nContent-Length: 12\r\n\r\n", .status = 304 },
        .{ .wire = "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 201 Created\r\nContent-Length: 5\r\n\r\nabcde", .status = 201, .body = "abcde" },
        .{ .wire = "HTTP/1.1 404 Missing\r\nTransfer-Encoding: Chunked\r\nConnection: x-close\r\n\r\n1;key=value\r\na\r\n2\r\nbc\r\n0\r\nX-Extra: end\r\n\r\n", .status = 404, .body = "abc" },
        .{ .wire = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: extra, close\r\n\r\nok", .status = 200, .body = "ok", .closed = true },
    }, 0..) |case, i| {
        try pair.reply(case.wire);
        const result = pair.exchange(case.status, case.head, .{ .exact = case.body });
        try t.expect(result.ok);
        try t.expectEqual(case.status, result.status_code);
        try t.expectEqual(case.body.len, result.bytes);
        try t.expectEqual(i != 0, result.reused);
        try t.expectEqual(case.closed, result.server_closed);
    }
}

test "unframed response is read through EOF and cannot be reused" {
    var buf: [64]u8 = undefined;
    var pair = try Pair.open(&buf);
    defer pair.deinit();
    try pair.reply("HTTP/1.1 200 OK\r\n\r\nclose delimited");
    try pair.server.shutdown(t.io, .send);
    var capture: [5]u8 = undefined;
    const result = pair.exchange(200, false, .{ .any_capture = &capture });
    try t.expect(result.ok and result.server_closed);
    try t.expectEqualStrings("close", capture[0..result.captured_len]);
    try t.expectEqual(@as(u64, 15), result.bytes);
}

test "response errors have a stage and cannot count as successes" {
    const Case = struct { wire: []const u8, stage: common.FailStage };
    for ([_]Case{
        .{ .wire = "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nab", .stage = .read_head },
        .{ .wire = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\n", .stage = .read_head },
        .{ .wire = "HTTP/1.1 200 OK\r\nTransfer-Encoding: xchunked\r\n\r\n", .stage = .read_head },
        .{ .wire = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx", .stage = .body },
        .{ .wire = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nokXX0\r\n\r\n", .stage = .body },
        .{ .wire = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nno", .stage = .body },
        .{ .wire = "HTTP/1.1 503 Busy\r\nContent-Length: 2\r\n\r\nok", .stage = .status },
    }) |case| {
        var buf: [64]u8 = undefined;
        var pair = try Pair.open(&buf);
        defer pair.deinit();
        try pair.reply(case.wire);
        try pair.server.shutdown(t.io, .send);
        const result = pair.exchange(200, false, .{ .exact = "ok" });
        try t.expect(!result.ok);
        try t.expectEqual(case.stage, result.fail_stage.?);
        try t.expectEqual(@as(u64, 0), pair.client.requests_completed);
    }
}

test "expired connect deadline and silent loopback peer are bounded" {
    const expired: Io.Timeout = .{ .deadline = .now(t.io, .awake) };
    try t.expectError(error.Timeout, waitConnected(t.io, -1, expired));
    var buf: [64]u8 = undefined;
    var pair = try Pair.open(&buf);
    defer pair.deinit();
    const result = send(&pair.client, "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n", null, .discard_any, 200, false, false, 30, .now(t.io, .awake));
    try t.expectEqual(common.FailStage.timeout, result.fail_stage.?);
}

test "a refused loopback connection reports its asynchronous socket error" {
    // Hold the port without listening. No other process can claim the port.
    const socket = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).bind(t.io, .{ .mode = .stream });
    defer socket.close(t.io);
    const target = Endpoint{ .address = socket.address, .host = "127.0.0.1", .target = "/" };
    var buf: [64]u8 = undefined;
    try t.expectError(error.ConnectionRefused, connect(t.io, target, &buf, 500));
}

test "DNS produces one pinned address for every dial without rewriting Host" {
    // Populate a fake DNS result queue. No system nameserver is contacted.
    const Lookup = struct {
        var calls: usize = 0;

        fn run(_: ?*anyopaque, name: Io.net.HostName, queue: *Io.Queue(Io.net.HostName.LookupResult), opts: Io.net.HostName.LookupOptions) Io.net.HostName.LookupError!void {
            defer queue.close(t.io);
            calls += 1;
            if (!std.mem.eql(u8, name.bytes, "benchmark.test")) return error.UnknownHostName;
            for (0..41) |i| {
                const address: Io.net.IpAddress = if (i == 40) .{ .ip4 = .loopback(opts.port) } else .{ .ip6 = .loopback(opts.port) };
                queue.putOne(t.io, .{ .address = address }) catch |err| switch (err) {
                    error.Closed => unreachable,
                    error.Canceled => return error.Canceled,
                };
            }
        }
    };
    var listener = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(t.io, .{});
    defer listener.deinit(t.io);
    var vtable = t.io.vtable.*;
    vtable.netLookup = Lookup.run;
    var io = t.io;
    io.vtable = &vtable;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const url = try arena.allocator().print("http://benchmark.test:{d}/", .{listener.socket.address.getPort()});
    const endpoint = try resolve(io, arena.allocator(), url);
    try t.expectEqualStrings(url[7 .. url.len - 1], endpoint.host);
    try t.expect(listener.socket.address.eql(&endpoint.address));
    for (0..2) |_| {
        var buf: [64]u8 = undefined;
        var conn = try connect(io, endpoint, &buf, 500);
        defer conn.close();
        const accepted = try listener.accept(io);
        accepted.close(io);
    }
    try t.expectEqual(@as(usize, 1), Lookup.calls);
}

test "connect accepts an IPv6 loopback origin" {
    var listener = (Io.net.IpAddress{ .ip6 = .loopback(0) }).listen(t.io, .{}) catch |err| switch (err) {
        error.AddressFamilyUnsupported, error.AddressUnavailable => return error.SkipZigTest,
        else => return err,
    };
    defer listener.deinit(t.io);
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const url = try arena.allocator().print("http://[::1]:{d}/", .{listener.socket.address.getPort()});
    const target = try resolve(t.io, arena.allocator(), url);
    var buf: [64]u8 = undefined;
    var conn = try connect(t.io, target, &buf, 500);
    defer conn.close();
    const accepted = try listener.accept(t.io);
    accepted.close(t.io);
}
