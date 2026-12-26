//! Wire contract for the managed multipart upload workloads.
const std = @import("std");
const common = @import("common.zig");

pub const header = "--bench\r\nContent-Disposition: form-data; name=\"file\"; filename=\"test.csv\"\r\n\r\n";
pub const trailer = "\r\n--bench--\r\n";
const bytes_64k = 64 * 1024;
const Text = []const u8;

pub const cases = [_]Case{
    .{ .name = "stream_upload_64k", .size = bytes_64k, .expected = "ok", .quick_n = 15, .default_n = 60 },
    .{ .name = "stream_upload_1m", .size = 1024 * 1024, .expected = "ok:1048576", .quick_n = 4, .default_n = 12 },
    .{ .name = "stream_upload_16m", .size = 16 * 1024 * 1024, .expected = "ok:16777216", .quick_n = 2, .default_n = 3 },
};

pub const Case = struct {
    name: Text,
    size: usize,
    expected: Text,
    quick_n: usize,
    default_n: usize,

    pub fn route(self: Case, streaming: bool, matched: bool) ?Text {
        if (streaming or matched) return "/stream-upload";
        return if (self.size == bytes_64k) "/upload" else null;
    }

    pub fn bodyLen(self: Case) usize {
        return header.len + self.size + trailer.len;
    }

    pub fn makeBody(self: Case, gpa: std.mem.Allocator) ![]u8 {
        const body = try gpa.alloc(u8, self.bodyLen());
        @memcpy(body[0..header.len], header);
        @memset(body[header.len..][0..self.size], 'x');
        @memcpy(body[header.len + self.size ..], trailer);
        return body;
    }

    pub fn request(self: Case, buf: *[256]u8, path: Text) Text {
        return std.fmt.bufPrint(buf, "POST {s} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\nContent-Type: multipart/form-data; boundary=bench\r\nContent-Length: {d}\r\n\r\n", .{ path, self.bodyLen() }) catch unreachable;
    }
};

pub const Metadata = struct {
    path: Text,
    file_bytes: usize,
    body_bytes: usize,
    matched: bool,
    corruption_rejected: ?bool,
    duration_ms: ?u64,
    requests_per_client: ?usize,
};

/// A matched fixture must reject a same-size corrupt file. Run this once
/// in a disposable process so the probe cannot affect measured RSS or CPU.
pub fn checkCorruption(io: std.Io, gpa: std.mem.Allocator, port: u16) !void {
    const small = cases[0];
    const body = try small.makeBody(gpa);
    defer gpa.free(body);
    body[header.len + small.size - 2] = 'y';
    var headers: [256]u8 = undefined;
    var rbuf: [4096]u8 = undefined;
    var conn = try common.HttpConn.connect(io, port, &rbuf);
    defer conn.close();
    const res = conn.sendExpected(small.request(&headers, "/stream-upload"), body, .discard_any, false, 5000, null, 0, 400, false);
    if (!res.ok) return error.ExpectedCorruptUploadRejection;
}

test "matched fixtures get identical streaming routes, counts, payloads and byte lengths" {
    const t = std.testing;
    for (cases, 0..) |case, i| {
        const legacy = case.route(false, false);
        if (i == 0) try t.expectEqualStrings("/upload", legacy.?) else try t.expect(legacy == null);
        try t.expectEqualStrings("/stream-upload", case.route(true, false).?);
        const body = try case.makeBody(t.allocator);
        defer t.allocator.free(body);
        try t.expect(std.mem.startsWith(u8, body, header));
        try t.expect(std.mem.endsWith(u8, body, trailer));
        try t.expect(std.mem.allEqual(u8, body[header.len .. body.len - trailer.len], 'x'));
        var h1: [256]u8 = undefined;
        var h2: [256]u8 = undefined;
        const req = case.request(&h1, case.route(false, true).?);
        try t.expectEqualStrings(req, case.request(&h2, case.route(true, true).?));
        try t.expect(std.mem.endsWith(u8, req, try std.fmt.bufPrint(&h2, "Content-Length: {d}\r\n\r\n", .{body.len})));
        try t.expectEqualStrings(if (i == 0) "ok" else try std.fmt.bufPrint(&h2, "ok:{d}", .{case.size}), case.expected);
    }
}
