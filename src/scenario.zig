//! Parse and validate benchmark scenarios before opening any connections.
//! A Config borrows its arguments and arena for the lifetime of the run.
const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Text = []const u8;

pub const help =
    \\Usage
    \\  zig-http-bench run --url http://HOST[:PORT][/PATH] [options]
    \\  zig-http-bench run --scenario FILE [global options]
    \\
    \\Global options override matching fields in the JSON file.
    \\  --url URL                 Candidate URL, HTTP only
    \\  --baseline URL            Compare against a second HTTP endpoint
    \\  --pid N                   Collect statistics for this local server PID
    \\  --baseline-pid N          Collect statistics for the local baseline PID
    \\  --pairs N                 Repetitions, default 1 alone or 6 with a baseline
    \\  --client-cpus LIST        Linux CPU list for the load generator, e.g. 0-3,8
    \\  --order MODE              randomized (default) or alternating
    \\  --seed N                  Decimal or hex seed, default 0x20261226
    \\  --cooldown-ms N           Delay between runs, default 0
    \\  --max-time-wait N         Wait for at most N TCP TIME_WAIT sockets
    \\  --settle-timeout-ms N     Maximum time to wait, default 60000
    \\
    \\Single scenario options cannot be mixed with --scenario.
    \\  --name NAME               Scenario label (defaults to "default")
    \\  --path /PATH[?QUERY]      Replace the path and query on both endpoints
    \\  --method METHOD           HTTP method, default GET or POST with a body
    \\  --header 'Name: value'    Add a header, repeatable
    \\  --body TEXT               Send exact text
    \\  --body-file FILE          Send file bytes instead, up to 16 MiB
    \\  --expect-status N         Required final status, default 200
    \\  --expect-body TEXT        Match exact response bytes
    \\  --expect-body-file FILE   Match response against a binary file, up to 16 MiB
    \\  --clients N               Concurrent clients, 1 to 1024, default 8
    \\  --duration-ms N           Measurement time, default 2000
    \\  --requests N              Exact total requests instead of duration
    \\  --warmup-ms N             Unmeasured warmup, default 0
    \\  --rate N                  Requests per second across clients, 0 for closed loop
    \\  --timeout-ms N            Request timeout, 1 to 60000, default 5000
    \\  --keep-alive              Reuse connections (default)
    \\  --no-keep-alive           Use a fresh connection per request
    \\
    \\JSON uses snake_case keys and a nonempty scenarios array. Each scenario
    \\accepts headers as an array of strings, body as text and keep_alive as
    \\a boolean. Local body files are supported only on the command line.
    \\
;

pub const Order = enum { randomized, alternating };

pub const Config = struct {
    url: Text,
    baseline: ?Text = null,
    pid: ?i32 = null,
    baseline_pid: ?i32 = null,
    seed: u64 = 0x2026_1226,
    pairs: usize = 1,
    order: Order = .randomized,
    cooldown_ms: u32 = 0,
    client_cpus: ?Text = null,
    max_time_wait: ?usize = null,
    settle_timeout_ms: u32 = 60_000,
    scenarios: []const Scenario,
};

pub const Scenario = struct {
    name: Text,
    path: ?Text = null,
    method: Text = "GET",
    headers: []const Text = &.{},
    body: ?Text = null,
    expect_body: ?Text = null,
    expect_status: u16 = 200,
    clients: usize = 8,
    duration_ms: u64 = 2_000,
    requests: ?usize = null,
    warmup_ms: u32 = 0,
    rate: u64 = 0,
    timeout_ms: u32 = 5_000,
    keep_alive: bool = true,
};

const max_body = 16 * 1024 * 1024;
const max_document = 1024 * 1024;
const max_target = 8192;
const max_list = 64;

/// Safe to print on stderr. Paths, credentials, URL queries and request
/// payloads never become part of a diagnostic.
pub fn describeError(err: anyerror) Text {
    return switch (err) {
        error.UnknownOption => "Unknown run option. See the run help for supported flags.",
        error.DuplicateOption => "Specify each option once. Only --header can be repeated.",
        error.MissingOptionValue => "A run option is missing its value.",
        error.ConflictingKeepAlive => "Choose either --keep-alive or --no-keep-alive.",
        error.ScenarioOptionConflict => "Use only global options alongside --scenario.",
        error.ConflictingBody => "Choose either --body or --body-file.",
        error.ConflictingExpectedBody => "Choose either --expect-body or --expect-body-file.",
        error.ScenarioReadFailed => "Cannot read the scenario file.",
        error.BodyReadFailed => "Cannot read the request body file.",
        error.ExpectedBodyReadFailed => "Cannot read the expected response file.",
        error.ScenarioFileTooLarge => "A scenario file can contain at most 1 MiB.",
        error.BodyTooLarge => "Request and expected response bodies are limited to 16 MiB each.",
        error.InvalidScenarioJson => "Malformed JSON in the scenario file.",
        error.InvalidScenarioField => "A scenario field has the wrong type or exceeds its numeric range.",
        error.DuplicateField => "Duplicate JSON field in the scenario file.",
        error.UnknownField => "Unknown scenario field. Use snake_case keys and a scenarios array.",
        error.TooManyEntries => "Use at most 64 scenarios and 64 headers per scenario.",
        error.NoScenarios => "The scenario file requires a nonempty scenarios array.",
        error.MissingUrl => "Provide the candidate URL with --url or the top-level url field.",
        error.HttpOnly => "Endpoint URLs must start with http://.",
        error.InvalidUrl => "Use a valid HTTP host and optional port without credentials or fragments.",
        error.InvalidPath => "Use a path beginning with / and percent-encode spaces and non-ASCII bytes.",
        error.InvalidPid => "A local process ID must be a positive 32-bit integer.",
        error.MissingBaseline => "A baseline PID requires a baseline URL.",
        error.InvalidPairs => "Use 1 to 100 pairs.",
        error.InvalidOrder => "Choose randomized or alternating order.",
        error.InvalidSeed => "Use an unsigned 64-bit seed in decimal or hexadecimal.",
        error.InvalidCooldown => "Use a cooldown of 0 to 3600000 ms.",
        error.InvalidMaxTimeWait => "Use a nonnegative integer for --max-time-wait.",
        error.InvalidSettleTimeout => "Use a settle timeout of 1 to 3600000 ms.",
        error.InvalidName => "Use a nonempty UTF-8 name up to 96 bytes without control characters.",
        error.DuplicateScenarioName => "Use a distinct name for each scenario.",
        error.InvalidMethod => "Use GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS or QUERY.",
        error.HeadBody => "A HEAD request cannot include a body.",
        error.InvalidStatus => "Expected final status must be 200 to 599.",
        error.UnexpectedResponseBody => "HEAD, 204, 205 and 304 responses cannot have nonempty expected bodies.",
        error.InvalidHeader => "Use a valid HTTP header name followed by a colon and a single-line value.",
        error.ManagedHeader => "Host, connection, framing, upgrade and expectation headers are managed by the driver.",
        error.HeadersTooLarge => "Custom headers are limited to 32 KiB per scenario.",
        error.InvalidClients => "Use 1 to 1024 clients.",
        error.InvalidTimeout => "Use a request timeout of 1 to 60000 ms.",
        error.InvalidWarmup => "Use a warmup of 0 to 3600000 ms.",
        error.InvalidRate => "Use a rate of 0 to 1000000000 requests per second.",
        error.ConflictingLength => "Choose either a duration or an exact request count.",
        error.InvalidRequests => "Use a total request count of 1 to 1000000000.",
        error.InvalidDuration => "Use a duration of 1 to 86400000 ms.",
        else => @errorName(err),
    };
}

// Reject oversized arrays during parsing. A small file of empty objects can
// otherwise allocate hundreds of thousands of complete scenario structs.
fn List(comptime T: type) type {
    return struct {
        items: []const T = &.{},

        pub fn jsonParse(arena: Allocator, source: anytype, options: std.json.ParseOptions) std.json.ParseError(@TypeOf(source.*))!@This() {
            if (try source.next() != .array_begin) return error.UnexpectedToken;
            var list: std.ArrayList(T) = .empty;
            while (try source.peekNextTokenType() != .array_end) {
                if (list.items.len >= max_list) return error.LengthMismatch;
                if (T == Text and try source.peekNextTokenType() != .string) return error.UnexpectedToken;
                try list.append(arena, try std.json.innerParse(T, arena, source, options));
            }
            _ = try source.next();
            return .{ .items = list.items };
        }
    };
}

// Track explicitly provided values until CLI overrides and incompatible
// combinations have been resolved.
const Input = struct {
    name: ?Text = null,
    path: ?Text = null,
    method: ?Text = null,
    headers: List(Text) = .{},
    body: ?Text = null,
    expect_body: ?Text = null,
    expect_status: u16 = 200,
    clients: usize = 8,
    duration_ms: ?u64 = null,
    requests: ?usize = null,
    warmup_ms: u32 = 0,
    rate: u64 = 0,
    timeout_ms: u32 = 5000,
    keep_alive: bool = true,
};

const Document = struct {
    url: ?Text = null,
    baseline: ?Text = null,
    pid: ?i32 = null,
    baseline_pid: ?i32 = null,
    seed: ?u64 = null,
    pairs: ?usize = null,
    order: ?Text = null,
    cooldown_ms: ?u32 = null,
    client_cpus: ?Text = null,
    max_time_wait: ?usize = null,
    settle_timeout_ms: ?u32 = null,
    scenarios: List(Input) = .{},
};

const Flag = enum {
    url,
    baseline,
    pid,
    @"baseline-pid",
    scenario,
    pairs,
    order,
    seed,
    @"cooldown-ms",
    @"client-cpus",
    @"max-time-wait",
    @"settle-timeout-ms",
    name,
    path,
    method,
    header,
    body,
    @"body-file",
    @"expect-body",
    @"expect-body-file",
    @"expect-status",
    clients,
    @"duration-ms",
    requests,
    @"warmup-ms",
    rate,
    @"timeout-ms",
    @"keep-alive",
    @"no-keep-alive",
};

pub fn number(comptime T: type, value: Text, comptime invalid: anyerror) !T {
    for (value) |c| if (!std.ascii.isDigit(c)) return invalid;
    return std.fmt.parseUnsigned(T, value, 10) catch invalid;
}

fn parseSeed(value: Text) !u64 {
    if (!std.ascii.startsWithIgnoreCase(value, "0x")) return number(u64, value, error.InvalidSeed);
    for (value[2..]) |c| if (!std.ascii.isHex(c)) return error.InvalidSeed;
    return std.fmt.parseUnsigned(u64, value[2..], 16) catch error.InvalidSeed;
}

fn readFile(io: Io, arena: Allocator, path: Text, comptime kind: enum { document, body, expected }) !Text {
    const max = if (kind == .document) max_document else max_body;
    const failure = switch (kind) {
        .document => error.ScenarioReadFailed,
        .body => error.BodyReadFailed,
        .expected => error.ExpectedBodyReadFailed,
    };
    if (path.len == 0 or std.mem.findScalar(u8, path, 0) != null) return failure;
    return Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(max + 1)) catch |err| switch (err) {
        error.OutOfMemory, error.Canceled => return err,
        error.StreamTooLong => return if (kind == .document) error.ScenarioFileTooLarge else error.BodyTooLarge,
        else => return failure,
    };
}

fn loadDocument(io: Io, arena: Allocator, path: Text) !Document {
    const file = try readFile(io, arena, path, .document);
    return std.json.parseFromSliceLeaky(Document, arena, file, .{}) catch |err| switch (err) {
        error.OutOfMemory, error.UnknownField, error.DuplicateField => return err,
        error.LengthMismatch => return error.TooManyEntries,
        error.UnexpectedToken, error.Overflow, error.InvalidNumber, error.InvalidCharacter => return error.InvalidScenarioField,
        else => return error.InvalidScenarioJson,
    };
}

pub fn parse(io: Io, arena: Allocator, args: []const Text) !Config {
    var cli: Document = .{};
    var one: Input = .{};
    var file: ?Text = null;
    var body_file: ?Text = null;
    var expected_file: ?Text = null;
    var single = false;
    var headers: std.ArrayList(Text) = .empty;
    var seen: std.EnumSet(Flag) = .empty;
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (!std.mem.startsWith(u8, arg, "--")) return error.UnknownOption;
        const flag = std.meta.stringToEnum(Flag, arg[2..]) orelse return error.UnknownOption;
        if (flag != .header and seen.contains(flag)) return error.DuplicateOption;
        seen.insert(flag);
        if (flag == .@"keep-alive" or flag == .@"no-keep-alive") {
            if (seen.contains(.@"keep-alive") and seen.contains(.@"no-keep-alive")) return error.ConflictingKeepAlive;
            single = true;
            one.keep_alive = flag == .@"keep-alive";
            continue;
        }
        i += 1;
        if (i == args.len) return error.MissingOptionValue;
        if (flag != .body and flag != .@"expect-body" and std.mem.startsWith(u8, args[i], "--")) return error.MissingOptionValue;
        const value = args[i];
        switch (flag) {
            .scenario => file = value,
            .url => cli.url = value,
            .baseline => cli.baseline = value,
            .pid => cli.pid = try number(i32, value, error.InvalidPid),
            .@"baseline-pid" => cli.baseline_pid = try number(i32, value, error.InvalidPid),
            .pairs => cli.pairs = try number(usize, value, error.InvalidPairs),
            .order => cli.order = value,
            .seed => cli.seed = try parseSeed(value),
            .@"cooldown-ms" => cli.cooldown_ms = try number(u32, value, error.InvalidCooldown),
            .@"client-cpus" => cli.client_cpus = value,
            .@"max-time-wait" => cli.max_time_wait = try number(usize, value, error.InvalidMaxTimeWait),
            .@"settle-timeout-ms" => cli.settle_timeout_ms = try number(u32, value, error.InvalidSettleTimeout),
            else => {
                single = true;
                switch (flag) {
                    .name => one.name = value,
                    .path => one.path = value,
                    .method => one.method = value,
                    .header => {
                        if (headers.items.len == max_list) return error.TooManyEntries;
                        try headers.append(arena, value);
                    },
                    .body => one.body = value,
                    .@"body-file" => body_file = value,
                    .@"expect-body" => one.expect_body = value,
                    .@"expect-body-file" => expected_file = value,
                    .@"expect-status" => one.expect_status = try number(u16, value, error.InvalidStatus),
                    .clients => one.clients = try number(usize, value, error.InvalidClients),
                    .@"duration-ms" => one.duration_ms = try number(u64, value, error.InvalidDuration),
                    .requests => one.requests = try number(usize, value, error.InvalidRequests),
                    .@"warmup-ms" => one.warmup_ms = try number(u32, value, error.InvalidWarmup),
                    .rate => one.rate = try number(u64, value, error.InvalidRate),
                    .@"timeout-ms" => one.timeout_ms = try number(u32, value, error.InvalidTimeout),
                    else => unreachable,
                }
            },
        }
    }
    if (file != null and single) return error.ScenarioOptionConflict;
    if (body_file != null and one.body != null) return error.ConflictingBody;
    if (expected_file != null and one.expect_body != null) return error.ConflictingExpectedBody;
    const document = if (file) |path| try loadDocument(io, arena, path) else Document{};
    const url = cli.url orelse document.url orelse return error.MissingUrl;
    try validateUrl(url);
    const baseline = cli.baseline orelse document.baseline;
    if (baseline) |value| try validateUrl(value);
    const pid = cli.pid orelse document.pid;
    const baseline_pid = cli.baseline_pid orelse document.baseline_pid;
    if ((pid orelse 1) <= 0 or (baseline_pid orelse 1) <= 0) return error.InvalidPid;
    if (baseline_pid != null and baseline == null) return error.MissingBaseline;
    const pairs = cli.pairs orelse document.pairs orelse @as(usize, if (baseline != null) 6 else 1);
    if (pairs == 0 or pairs > 100) return error.InvalidPairs;
    const order = std.meta.stringToEnum(Order, cli.order orelse document.order orelse "randomized") orelse return error.InvalidOrder;
    const cooldown_ms = cli.cooldown_ms orelse document.cooldown_ms orelse 0;
    if (cooldown_ms > 3_600_000) return error.InvalidCooldown;
    const settle_ms = cli.settle_timeout_ms orelse document.settle_timeout_ms orelse 60_000;
    if (settle_ms == 0 or settle_ms > 3_600_000) return error.InvalidSettleTimeout;

    one.headers.items = headers.items;
    if (body_file) |path| one.body = try readFile(io, arena, path, .body);
    if (expected_file) |path| one.expect_body = try readFile(io, arena, path, .expected);
    const inputs: []const Input = if (file == null) &.{one} else document.scenarios.items;
    if (inputs.len == 0) return error.NoScenarios;
    const scenarios = try arena.alloc(Scenario, inputs.len);
    for (inputs, 0..) |input, index| {
        const name = input.name orelse if (inputs.len == 1) "default" else try arena.print("scenario-{d}", .{index + 1});
        for (scenarios[0..index]) |previous| {
            if (std.mem.eql(u8, previous.name, name)) return error.DuplicateScenarioName;
        }
        scenarios[index] = try finalize(input, name);
    }
    return .{
        .url = url,
        .baseline = baseline,
        .pid = pid,
        .baseline_pid = baseline_pid,
        .seed = cli.seed orelse document.seed orelse 0x2026_1226,
        .pairs = pairs,
        .order = order,
        .cooldown_ms = cooldown_ms,
        .client_cpus = cli.client_cpus orelse document.client_cpus,
        .max_time_wait = cli.max_time_wait orelse document.max_time_wait,
        .settle_timeout_ms = settle_ms,
        .scenarios = scenarios,
    };
}

fn finalize(input: Input, name: Text) !Scenario {
    if (name.len == 0 or name.len > 96 or std.mem.trim(u8, name, " ").len == 0 or !std.unicode.utf8ValidateSlice(name)) return error.InvalidName;
    for (name) |c| if (std.ascii.isControl(c)) return error.InvalidName;
    if (input.path) |path| {
        if (!std.mem.startsWith(u8, path, "/") or !validTarget(path)) return error.InvalidPath;
    }
    const method = std.meta.stringToEnum(std.http.Method, input.method orelse if (input.body != null) "POST" else "GET") orelse return error.InvalidMethod;
    if (method == .CONNECT or method == .TRACE) return error.InvalidMethod;
    if (method == .HEAD and input.body != null) return error.HeadBody;
    if (input.expect_status < 200 or input.expect_status > 599) return error.InvalidStatus;
    if (input.expect_body) |body| {
        if (body.len != 0 and (method == .HEAD or input.expect_status == 204 or input.expect_status == 205 or input.expect_status == 304)) return error.UnexpectedResponseBody;
        if (body.len > max_body) return error.BodyTooLarge;
    }
    if (input.body) |body| if (body.len > max_body) return error.BodyTooLarge;
    try validateHeaders(input.headers.items);
    if (input.clients == 0 or input.clients > 1024) return error.InvalidClients;
    if (input.timeout_ms == 0 or input.timeout_ms > 60_000) return error.InvalidTimeout;
    if (input.warmup_ms > 3_600_000) return error.InvalidWarmup;
    if (input.rate > 1_000_000_000) return error.InvalidRate;
    if (input.requests) |count| {
        if (input.duration_ms != null) return error.ConflictingLength;
        if (count == 0 or count > 1_000_000_000) return error.InvalidRequests;
    }
    if (input.duration_ms) |ms| if (ms == 0 or ms > 86_400_000) return error.InvalidDuration;
    return .{
        .name = name,
        .path = input.path,
        .method = @tagName(method),
        .headers = input.headers.items,
        .body = input.body,
        .expect_body = input.expect_body,
        .expect_status = input.expect_status,
        .clients = input.clients,
        .duration_ms = input.duration_ms orelse if (input.requests != null) @as(u64, 0) else 2_000,
        .requests = input.requests,
        .warmup_ms = input.warmup_ms,
        .rate = input.rate,
        .timeout_ms = input.timeout_ms,
        .keep_alive = input.keep_alive,
    };
}

fn validTarget(value: Text) bool {
    if (value.len > max_target) return false;
    for (value, 0..) |byte, i| {
        if (!std.ascii.isAlphanumeric(byte) and std.mem.findScalar(u8, "-._~!$&'()*+,;=:@/?%", byte) == null) return false;
        if (byte == '%') {
            if (i + 2 >= value.len or !std.ascii.isHex(value[i + 1]) or !std.ascii.isHex(value[i + 2])) return false;
            const decoded = std.fmt.parseUnsigned(u8, value[i + 1 ..][0..2], 16) catch return false;
            if (decoded == 0 or decoded == '\r' or decoded == '\n') return false;
        }
    }
    return true;
}

pub fn validateUrl(url: Text) !void {
    if (!std.ascii.startsWithIgnoreCase(url, "http://")) return error.HttpOnly;
    if (url.len > max_target) return error.InvalidUrl;
    const uri = std.Uri.parse(url) catch return error.InvalidUrl;
    if (uri.user != null or uri.password != null or uri.fragment != null or uri.port == 0) return error.InvalidUrl;
    if (!validTarget(uri.path.percent_encoded)) return error.InvalidUrl;
    if (uri.query) |q| if (!validTarget(q.percent_encoded)) return error.InvalidUrl;
    const host = (uri.host orelse return error.InvalidUrl).percent_encoded;
    if (host[0] == '[') {
        if (std.mem.findScalar(u8, host, '%') != null) return error.InvalidUrl;
        _ = Io.net.IpAddress.parseIp6(host[1 .. host.len - 1], 0) catch return error.InvalidUrl;
    } else {
        Io.net.HostName.validate(host) catch return error.InvalidUrl;
        for (host) |c| {
            if (!std.ascii.isDigit(c) and c != '.') break;
        } else _ = Io.net.IpAddress.parseIp4(host, 0) catch return error.InvalidUrl;
    }
    // std.Uri accepts extra text after ']' and Zig-style numeric separators.
    const rest = url["http://".len + host.len ..];
    const suffix = rest[0 .. std.mem.findAny(u8, rest, "/?") orelse rest.len];
    if (suffix.len != 0) {
        if (suffix[0] != ':' or suffix.len == 1) return error.InvalidUrl;
        _ = try number(u16, suffix[1..], error.InvalidUrl);
    }
}

fn validateHeaders(headers: []const Text) !void {
    var bytes: usize = 0;
    for (headers) |header| {
        if (header.len > 32 * 1024 - bytes) return error.HeadersTooLarge;
        bytes += header.len;
        const name, const value = std.mem.cutScalar(u8, header, ':') orelse return error.InvalidHeader;
        if (name.len == 0) return error.InvalidHeader;
        for (name) |c| {
            if (!std.ascii.isAlphanumeric(c) and std.mem.findScalar(u8, "!#$%&'*+-.^_`|~", c) == null) return error.InvalidHeader;
        }
        for (value) |c| if (std.ascii.isControl(c) and c != '\t') return error.InvalidHeader;
        for ([_]Text{ "host", "connection", "content-length", "transfer-encoding", "expect", "upgrade", "te", "trailer", "keep-alive", "proxy-connection" }) |managed| {
            if (std.ascii.eqlIgnoreCase(name, managed)) return error.ManagedHeader;
        }
    }
}

test "single target defaults and paired options with an exact offered request count" {
    const t = std.testing;
    var memory = std.heap.ArenaAllocator.init(t.allocator);
    defer memory.deinit();
    const url = "http://localhost:8080/health?value=a%20b";
    const alone = try parse(t.io, memory.allocator(), &.{ "--url", url });
    try t.expectEqualStrings(url, alone.url);
    try t.expectEqual(1, alone.pairs);
    try t.expectEqual(.randomized, alone.order);
    try t.expectEqual(1, alone.scenarios.len);
    const one = alone.scenarios[0];
    try t.expectEqualStrings("GET", one.method);
    try t.expectEqual(2_000, one.duration_ms);
    try t.expect(one.keep_alive and one.path == null and one.requests == null);
    const pair = try parse(t.io, memory.allocator(), &.{
        "--url",           url,           "--baseline",      "http://[::1]:8100", "--seed",         "0x1234",
        "--requests",      "21",          "--rate",          "50",                "--clients",      "8",
        "--order",         "alternating", "--pid",           "25",                "--baseline-pid", "55",
        "--max-time-wait", "0",           "--no-keep-alive",
    });
    try t.expectEqual(6, pair.pairs);
    try t.expectEqual(.alternating, pair.order);
    try t.expectEqual(0x1234, pair.seed);
    try t.expectEqual(25, pair.pid.?);
    try t.expectEqual(55, pair.baseline_pid.?);
    try t.expectEqual(0, pair.max_time_wait.?);
    try t.expectEqual(60_000, pair.settle_timeout_ms);
    const offered = pair.scenarios[0];
    try t.expectEqual(21, offered.requests.?);
    try t.expectEqual(0, offered.duration_ms);
    try t.expectEqual(50, offered.rate);
    try t.expect(!offered.keep_alive);
}

test "scenario file preserves order and exact bytes while global command options win" {
    const t = std.testing;
    var memory = std.heap.ArenaAllocator.init(t.allocator);
    defer memory.deinit();
    const arena = memory.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(arena, &.{ t.TmpDir.parent_dir_path, &tmp.sub_path, "cases.json" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "cases.json", .data =
        \\{
        \\  "url": "http://localhost/a", "baseline": "http://localhost/b", "pid": 1, "baseline_pid": 2,
        \\  "pairs": 8, "order": "alternating", "seed": 42, "cooldown_ms": 12,
        \\  "max_time_wait": 250, "settle_timeout_ms": 6000,
        \\  "scenarios": [
        \\    {"name": "create", "path": "/item?lang=en", "method": "PUT",
        \\     "headers": ["Content-Type: text/plain", "X-Test: one:two"], "body": "a\u0000b\r\n",
        \\     "expect_status": 201, "expect_body": "", "requests": 3, "clients": 2,
        \\     "rate": 20, "keep_alive": false, "timeout_ms": 15, "warmup_ms": 50},
        \\    {"duration_ms": 100}
        \\  ]
        \\}
    });
    const defaults = try parse(t.io, arena, &.{ "--scenario", path });
    try t.expectEqualStrings("http://localhost/a", defaults.url);
    try t.expectEqualStrings("http://localhost/b", defaults.baseline.?);
    try t.expectEqual(1, defaults.pid.?);
    try t.expectEqual(2, defaults.baseline_pid.?);
    try t.expectEqual(8, defaults.pairs);
    try t.expectEqual(42, defaults.seed);
    try t.expectEqual(.alternating, defaults.order);
    try t.expectEqual(250, defaults.max_time_wait.?);
    try t.expectEqual(6000, defaults.settle_timeout_ms);

    const cfg = try parse(t.io, arena, &.{
        "--url",          "http://a", "--seed",          "0",        "--pairs",             "3",  "--order", "randomized",
        "--scenario",     path,       "--baseline",      "http://b", "--cooldown-ms",       "25", "--pid",   "100",
        "--baseline-pid", "101",      "--max-time-wait", "5",        "--settle-timeout-ms", "20",
    });
    try t.expectEqualStrings("http://a", cfg.url);
    try t.expectEqualStrings("http://b", cfg.baseline.?);
    try t.expectEqual(100, cfg.pid.?);
    try t.expectEqual(101, cfg.baseline_pid.?);
    try t.expectEqual(3, cfg.pairs);
    try t.expectEqual(0, cfg.seed);
    try t.expectEqual(.randomized, cfg.order);
    try t.expectEqual(25, cfg.cooldown_ms);
    try t.expectEqual(5, cfg.max_time_wait.?);
    try t.expectEqual(20, cfg.settle_timeout_ms);
    try t.expectEqual(2, cfg.scenarios.len);
    const create = cfg.scenarios[0];
    try t.expectEqualStrings("create", create.name);
    try t.expectEqualStrings("PUT", create.method);
    try t.expectEqualStrings("/item?lang=en", create.path.?);
    try t.expectEqualStrings("X-Test: one:two", create.headers[1]);
    try t.expectEqualStrings("a\x00b\r\n", create.body.?);
    try t.expectEqualStrings("", create.expect_body.?);
    try t.expectEqual(201, create.expect_status);
    try t.expectEqual(3, create.requests.?);
    try t.expectEqual(2, create.clients);
    try t.expectEqual(20, create.rate);
    try t.expectEqual(15, create.timeout_ms);
    try t.expectEqual(50, create.warmup_ms);
    try t.expect(!create.keep_alive);
    try t.expectEqualStrings("scenario-2", cfg.scenarios[1].name);
    try t.expectEqual(100, cfg.scenarios[1].duration_ms);
    try t.expect(cfg.scenarios[1].keep_alive);
}

test "send exact body file bytes and preserve repeated headers" {
    const t = std.testing;
    var memory = std.heap.ArenaAllocator.init(t.allocator);
    defer memory.deinit();
    const arena = memory.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const payload = "\xff\x00a\n\r\n";
    const path = try std.fs.path.join(arena, &.{ t.TmpDir.parent_dir_path, &tmp.sub_path, "body.bin" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "body.bin", .data = payload });
    const cfg = try parse(t.io, arena, &.{
        "--url",    "http://127.0.0.1/upload", "--body-file",     path,  "--header",      "X-Test: 1",
        "--header", "X-Test: 2",               "--expect-status", "201", "--expect-body", "--ok",
    });
    const s = cfg.scenarios[0];
    try t.expectEqualStrings("POST", s.method);
    try t.expectEqualStrings(payload, s.body.?);
    try t.expectEqualStrings("X-Test: 1", s.headers[0]);
    try t.expectEqualStrings("X-Test: 2", s.headers[1]);
    try t.expectEqualStrings("--ok", s.expect_body.?);
    try t.expectEqual(201, s.expect_status);
}

test "read binary expectations before connecting and keep file access on the CLI" {
    const t = std.testing;
    var memory = std.heap.ArenaAllocator.init(t.allocator);
    defer memory.deinit();
    const arena = memory.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const payload = "\x00\xff\r\nbinary";
    const path = try std.fs.path.join(arena, &.{ t.TmpDir.parent_dir_path, &tmp.sub_path, "expected" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "expected", .data = payload });
    const cfg = try parse(t.io, arena, &.{ "--url", "http://a", "--expect-body-file", path });
    try t.expectEqualStrings("GET", cfg.scenarios[0].method);
    try t.expectEqualSlices(u8, payload, cfg.scenarios[0].expect_body.?);
    try t.expectError(error.ConflictingExpectedBody, parse(t.io, arena, &.{ "--expect-body", "", "--expect-body-file", path }));
    try t.expectError(error.ScenarioOptionConflict, parse(t.io, arena, &.{ "--scenario", "absent", "--expect-body-file", path }));
    try t.expectError(error.ExpectedBodyReadFailed, parse(t.io, arena, &.{ "--url", "http://a", "--expect-body-file", "" }));
    try t.expectError(error.UnexpectedResponseBody, parse(t.io, arena, &.{ "--url", "http://a", "--method", "HEAD", "--expect-body-file", path }));
}

test "reject malformed arguments, contradictory options, excessive load and invalid wire values" {
    const t = std.testing;
    var memory = std.heap.ArenaAllocator.init(t.allocator);
    defer memory.deinit();
    const arena = memory.allocator();
    try t.expectError(error.MissingUrl, parse(t.io, arena, &.{}));
    try t.expectError(error.MissingOptionValue, parse(t.io, arena, &.{"--url"}));
    try t.expectError(error.UnknownOption, parse(t.io, arena, &.{"--bogus"}));
    try t.expectError(error.ScenarioOptionConflict, parse(t.io, arena, &.{ "--scenario", "absent", "--method", "GET" }));
    try t.expectError(error.ConflictingBody, parse(t.io, arena, &.{ "--body", "x", "--body-file", "absent" }));
    try t.expectError(error.ConflictingKeepAlive, parse(t.io, arena, &.{ "--keep-alive", "--no-keep-alive" }));
    try t.expectError(error.DuplicateOption, parse(t.io, arena, &.{ "--rate", "1", "--rate", "2" }));
    try t.expectError(error.ConflictingLength, parse(t.io, arena, &.{ "--url", "http://a", "--duration-ms", "1", "--requests", "1" }));
    try t.expectError(error.HeadBody, parse(t.io, arena, &.{ "--url", "http://a", "--method", "HEAD", "--body", "x" }));
    try t.expectError(error.UnexpectedResponseBody, parse(t.io, arena, &.{ "--url", "http://a", "--expect-status", "204", "--expect-body", "x" }));
    for ([_]struct { Text, Text, anyerror }{
        .{ "--clients", "0", error.InvalidClients },                        .{ "--clients", "1025", error.InvalidClients },
        .{ "--rate", "1000000001", error.InvalidRate },                     .{ "--rate", "1.5", error.InvalidRate },
        .{ "--timeout-ms", "60001", error.InvalidTimeout },                 .{ "--warmup-ms", "-1", error.InvalidWarmup },
        .{ "--duration-ms", "0", error.InvalidDuration },                   .{ "--requests", "0", error.InvalidRequests },
        .{ "--pairs", "0", error.InvalidPairs },                            .{ "--order", "unknown", error.InvalidOrder },
        .{ "--seed", "0x", error.InvalidSeed },                             .{ "--pid", "0", error.InvalidPid },
        .{ "--baseline-pid", "2", error.MissingBaseline },                  .{ "--max-time-wait", "-1", error.InvalidMaxTimeWait },
        .{ "--settle-timeout-ms", "0", error.InvalidSettleTimeout },        .{ "--expect-status", "101", error.InvalidStatus },
        .{ "--name", "one\ntwo", error.InvalidName },                       .{ "--method", "CONNECT", error.InvalidMethod },
        .{ "--method", "GET\r\n", error.InvalidMethod },                    .{ "--path", "relative", error.InvalidPath },
        .{ "--path", "/raw space", error.InvalidPath },                     .{ "--path", "/%0d%0a", error.InvalidPath },
        .{ "--path", "/x#anchor", error.InvalidPath },                      .{ "--path", "/x\r\nX: y", error.InvalidPath },
        .{ "--header", "Content-Length: 100", error.ManagedHeader },        .{ "--header", "ExPeCt: value", error.ManagedHeader },
        .{ "--header", "HOST: host", error.ManagedHeader },                 .{ "--header", "Upgrade: websocket", error.ManagedHeader },
        .{ "--header", "Transfer-Encoding: chunked", error.ManagedHeader }, .{ "--header", "bad name: a", error.InvalidHeader },
        .{ "--header", "A: b\r\nsecret: x", error.InvalidHeader },          .{ "--header", "X: a\x7f", error.InvalidHeader },
        .{ "--header", "X: a\x00", error.InvalidHeader },                   .{ "--header", "Host :a", error.InvalidHeader },
        .{ "--baseline", "https://a", error.HttpOnly },                     .{ "--baseline", "http://secret@test/", error.InvalidUrl },
        .{ "--baseline", "http://a:0/", error.InvalidUrl },                 .{ "--baseline", "http://a/\n", error.InvalidUrl },
        .{ "--baseline", "http://[::1]oops", error.InvalidUrl },            .{ "--baseline", "http://a/?id=%0a", error.InvalidUrl },
    }) |case| {
        try t.expectError(case[2], parse(t.io, arena, &.{ "--url", "http://a", case[0], case[1] }));
        try t.expect(std.mem.find(u8, describeError(case[2]), "secret") == null);
    }
}

test "reject invalid scenario documents and check values after JSON escape decoding" {
    const t = std.testing;
    var memory = std.heap.ArenaAllocator.init(t.allocator);
    defer memory.deinit();
    const arena = memory.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(arena, &.{ t.TmpDir.parent_dir_path, &tmp.sub_path, "invalid.json" });
    for ([_]struct { Text, anyerror }{
        .{ "{", error.InvalidScenarioJson },
        .{ "{}", error.NoScenarios },
        .{ "{\"scenarios\":[]}", error.NoScenarios },
        .{ "{\"scenarios\":[{\"client\":8}]}", error.UnknownField },
        .{ "{\"scenarios\":[{\"clients\":8,\"clients\":4}]}", error.DuplicateField },
        .{ "{\"scenarios\":[{\"requests\":1,\"duration_ms\":2000}]}", error.ConflictingLength },
        .{ "{\"scenarios\":[{\"headers\":[\"X: a\\r\\nsecret: b\"]}]}", error.InvalidHeader },
        .{ "{\"scenarios\":[{\"headers\":[\"Connection: close\"]}]}", error.ManagedHeader },
        .{ "{\"scenarios\":[{\"headers\":[42]}]}", error.InvalidScenarioField },
        .{ "{\"scenarios\":[{\"name\":\"dup\"},{\"name\":\"dup\"}]}", error.DuplicateScenarioName },
    }) |case| {
        try tmp.dir.writeFile(t.io, .{ .sub_path = "invalid.json", .data = case[0] });
        try t.expectError(case[1], parse(t.io, arena, &.{ "--scenario", path, "--url", "http://localhost" }));
    }
    for ([_]Text{ "{}", "\"X: y\"" }) |item| {
        var buf: [1024]u8 = undefined;
        var w = Io.Writer.fixed(&buf);
        const headers = item[0] == '"';
        try w.writeAll(if (headers) "{\"scenarios\":[{\"headers\":[" else "{\"scenarios\":[");
        for (0..max_list) |_| try w.print("{s},", .{item});
        try w.writeAll(item);
        try w.writeAll(if (headers) "]}]}" else "]}");
        try tmp.dir.writeFile(t.io, .{ .sub_path = "invalid.json", .data = w.buffered() });
        try t.expectError(error.TooManyEntries, parse(t.io, arena, &.{ "--scenario", path, "--url", "http://localhost" }));
    }
}
