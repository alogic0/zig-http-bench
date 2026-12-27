//! Workload contract for the optional web application fixtures. Keep this
//! independent of either server so incorrect response bodies fail the run.
const std = @import("std");
const common = @import("common.zig");
const upload = @import("upload.zig");
const worker = @import("worker.zig");
const Spec = worker.WorkloadSpec;
const Text = []const u8;

const base = " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: keep-alive\r\n";
const auth = "Authorization: Bearer app-demo-token\r\n";
const cookies = "Cookie: theme=light; session=session-42; locale=en-US\r\n";
const account = "GET /app/accounts/42?view=summary" ++ base;
const search_body = "{\"account\":42,\"tags\":[\"new\",\"west\"],\"active\":true,\"limit\":25}";
const file: [65536]u8 = @splat('x');
const multipart_body = upload.header ++ file ++ upload.trailer;

fn post(comptime path: Text, comptime content_type: Text, comptime len: usize) Text {
    return "POST " ++ path ++ base ++ auth ++ cookies ++ "Content-Type: " ++ content_type ++
        std.fmt.comptimePrint("\r\nContent-Length: {d}\r\n\r\n", .{len});
}

const page = "<!doctype html><html lang=\"en\"><head><title>Accounts</title>" ++
    "<link rel=\"stylesheet\" href=\"/app/assets/site.css\"></head>" ++
    "<body><main id=\"account\"></main><script src=\"/app/assets/site.js\"></script></body></html>";
const css = "body{margin:0;font:16px system-ui}main{max-width:60rem;margin:auto}/*" ++ @as([4096]u8, @splat('.')) ++ "*/";
const js = "document.querySelector('#account').textContent='Accounts';/*" ++ @as([16384]u8, @splat('-')) ++ "*/";

pub const routes = [_]Spec{
    .{
        .name = "account",
        .req_headers = account ++ auth ++ cookies ++ "\r\n",
        .expected = .{ .exact = "{\"id\":42,\"view\":\"summary\",\"locale\":\"en-US\",\"active\":true}" },
    },
    .{
        .name = "json_post",
        .req_headers = post("/app/search", "application/json", search_body.len),
        .req_body = search_body,
        .expected = .{ .exact = "{\"tags\":[\"new\",\"west\"],\"active\":true,\"limit\":25}" },
    },
    .{
        .name = "multipart",
        .req_headers = post("/app/import", "multipart/form-data; boundary=bench", multipart_body.len),
        .req_body = multipart_body,
        .expected = .{ .exact = "{\"bytes\":65536}" },
    },
    .{ .name = "html", .req_headers = "GET /app/index.html" ++ base ++ "\r\n", .expected = .{ .exact = page } },
    .{ .name = "css", .req_headers = "GET /app/assets/site.css" ++ base ++ "\r\n", .expected = .{ .exact = css } },
    .{ .name = "js", .req_headers = "GET /app/assets/site.js" ++ base ++ "\r\n", .expected = .{ .exact = js } },
};

fn checkRejection(io: std.Io, port: u16, headers: Text, body: ?Text, status: u16) !void {
    var buf: [4096]u8 = undefined;
    var conn = try common.HttpConn.connect(io, port, &buf);
    defer conn.close();
    const expected: common.ExpectedBody = .{ .exact = if (status == 401) "unauthorized" else "bad request" };
    const res = conn.sendExpected(headers, body, expected, false, 5000, null, 0, status, false);
    if (!res.ok) return error.ExpectedAppRejection;
}

/// Test invalid inputs outside measured requests. A fixture returning canned
/// success responses or ignoring a header or the upload contents must fail.
pub fn preflight(io: std.Io, gpa: std.mem.Allocator, port: u16) !void {
    try checkRejection(io, port, account ++ "Authorization: Bearer expired\r\n" ++ cookies ++ "\r\n", null, 401);
    try checkRejection(io, port, account ++ auth ++ "Cookie: session=expired; locale=en-US\r\n\r\n", null, 401);
    try checkRejection(io, port, "GET /app/accounts/99?view=summary" ++ base ++ auth ++ cookies ++ "\r\n", null, 400);
    inline for (.{ "{", "{\"account\":42,\"tags\":[\"new\"],\"active\":true,\"limit\":0}" }) |invalid| {
        try checkRejection(io, port, post("/app/search", "application/json", invalid.len), invalid, 400);
    }
    const corrupt = try gpa.dupe(u8, multipart_body);
    defer gpa.free(corrupt);
    corrupt[upload.header.len + file.len - 2] = 'y';
    try checkRejection(io, port, routes[@backingInt(worker.App.Kind.multipart)].req_headers, corrupt, 400);
}

test "app requests map names to counters, check fixed bodies and send precise content lengths" {
    const t = std.testing;
    inline for (routes, 0..) |route, i| {
        const key: worker.App.Kind = @fromBackingInt(i);
        try t.expectEqualStrings(@tagName(key), route.name);
        try t.expect(route.expected.exact.len > 0);
        try t.expect(std.mem.endsWith(u8, route.req_headers, "\r\n\r\n"));
        if (route.req_body) |body| {
            const suffix = std.fmt.comptimePrint("Content-Length: {d}\r\n\r\n", .{body.len});
            try t.expect(std.mem.endsWith(u8, route.req_headers, suffix));
        }
    }
}
