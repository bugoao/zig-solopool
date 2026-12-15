const std = @import("std");
pub const Allocator = std.mem.Allocator;
pub const List = std.array_list.Managed;
pub var io: std.Io = undefined;
pub var alloc: Allocator = std.heap.smp_allocator;
pub var stopping: std.atomic.Value(bool) = .init(false);
pub const LogLevel = enum { debug, info, warn, err };
pub var log_level: LogLevel = .info;
pub const Mutex = struct {
    inner: std.Io.Mutex = .init,
    pub fn lock(m: *Mutex) void {
        m.inner.lockUncancelable(io);
    }
    pub fn unlock(m: *Mutex) void {
        m.inner.unlock(io);
    }
};
pub fn now() i64 {
    return @intCast(@divFloor(std.Io.Timestamp.now(io, .real).nanoseconds, 1_000_000));
}
pub fn mono() i64 {
    return @intCast(@divFloor(std.Io.Timestamp.now(io, .awake).nanoseconds, 1_000_000));
}
pub fn sleep(ms: i64) void {
    std.Io.sleep(io, .fromMilliseconds(ms), .awake) catch {};
}
pub fn timeout(ms: i64) std.Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(ms), .clock = .awake } };
}
pub fn json(a: Allocator, value: anytype) ![]u8 {
    return std.json.Stringify.valueAlloc(a, value, .{});
}
pub fn parse(a: Allocator, bytes: []const u8) !std.json.Parsed(std.json.Value) {
    return std.json.parseFromSlice(std.json.Value, a, bytes, .{ .allocate = .alloc_always, .max_value_len = 32 * 1024 * 1024 });
}
pub fn get(v: std.json.Value, key: []const u8) std.json.Value {
    return if (v == .object) v.object.get(key) orelse .null else .null;
}
pub fn str(v: std.json.Value) []const u8 {
    return if (v == .string) v.string else "";
}
pub fn int(v: std.json.Value, fallback: i64) i64 {
    return if (v == .integer) v.integer else fallback;
}
pub fn num(v: std.json.Value, fallback: f64) f64 {
    return switch (v) {
        .integer => @floatFromInt(v.integer),
        .float => v.float,
        else => fallback,
    };
}
pub fn boolean(v: std.json.Value, fallback: bool) bool {
    return if (v == .bool) v.bool else fallback;
}
pub fn readFile(a: Allocator, path: []const u8, limit: usize) ![]u8 {
    return std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(limit));
}
pub fn readFileUnbounded(a: Allocator, path: []const u8) ![]u8 {
    return std.Io.Dir.cwd().readFileAlloc(io, path, a, .unlimited);
}
pub fn mkdir(path: []const u8) !void {
    try std.Io.Dir.cwd().createDirPath(io, path);
}
pub fn remove(path: []const u8) void {
    std.Io.Dir.cwd().deleteFile(io, path) catch {};
}
pub fn atomicFile(path: []const u8, bytes: []const u8) !void {
    const tmp = try std.fmt.allocPrint(alloc, "{s}.tmp", .{path});
    defer alloc.free(tmp);
    const file = try std.Io.Dir.cwd().createFile(io, tmp, .{});
    {
        defer file.close(io);
        try file.writeStreamingAll(io, bytes);
        try file.sync(io);
    }
    try std.Io.Dir.rename(.cwd(), tmp, .cwd(), path, io);
}

/// A synced file alone does not make its renamed directory entry durable.
pub fn durableFile(path: []const u8, bytes: []const u8) !void {
    try atomicFile(path, bytes);
    if (@import("builtin").os.tag != .linux) return;
    // Zig opens directories with O_PATH unless iteration is requested.
    const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{ .iterate = true });
    defer parent.close(io);
    const linux = std.os.linux;
    while (true) switch (linux.errno(linux.fsync(parent.handle))) {
        .SUCCESS => return,
        .INTR => continue,
        .NOSPC => return error.NoSpaceLeft,
        .DQUOT => return error.DiskQuota,
        .IO => return error.InputOutput,
        else => return error.DirectorySyncFailed,
    };
}

var log_mutex: Mutex = .{};
pub fn setLogLevel(value: []const u8) void {
    log_level = if (std.ascii.eqlIgnoreCase(value, "debug")) .debug else if (std.ascii.eqlIgnoreCase(value, "warn")) .warn else if (std.ascii.eqlIgnoreCase(value, "error")) .err else .info;
}
pub fn log(comptime event: []const u8, value: anytype) void {
    writeLog(.info, event, value);
}
pub fn warn(comptime event: []const u8, value: anytype) void {
    writeLog(.warn, event, value);
}
pub fn errorLog(comptime event: []const u8, value: anytype) void {
    writeLog(.err, event, value);
}
pub fn debugLog(comptime event: []const u8, value: anytype) void {
    writeLog(.debug, event, value);
}
/// Format numeric values, units and addresses without allocating field strings.
pub fn fmt(comptime pattern: []const u8, args: anytype) Formatted(pattern, @TypeOf(args)) {
    return .{ .args = args };
}
fn Formatted(comptime pattern: []const u8, comptime T: type) type {
    return struct {
        args: T,
        pub fn format(value: @This(), writer: *std.Io.Writer) std.Io.Writer.Error!void {
            try writer.print(pattern, value.args);
        }
    };
}
fn writeLog(comptime level: LogLevel, comptime event: []const u8, value: anytype) void {
    if (@backingInt(level) < @backingInt(log_level)) return;
    var output = std.Io.Writer.Allocating.init(alloc);
    defer output.deinit();
    log_mutex.lock();
    defer log_mutex.unlock();
    const ns = std.Io.Timestamp.now(io, .real).nanoseconds;
    const seconds: std.time.epoch.EpochSeconds = .{ .secs = @intCast(@divFloor(@max(0, ns), 1_000_000_000)) };
    const year = seconds.getEpochDay().calculateYearDay();
    const date = year.calculateMonthDay();
    const time = seconds.getDaySeconds();
    const micros: u32 = @intCast(@divFloor(@mod(ns, 1_000_000_000), 1000));
    const label = switch (level) {
        .debug => "DEBUG",
        .info => " INFO",
        .warn => " WARN",
        .err => "ERROR",
    };
    output.writer.print("{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>6}Z {s} {s}", .{
        year.year,              date.month.numeric(),      @as(u8, date.day_index) + 1,
        time.getHoursIntoDay(), time.getMinutesIntoHour(), time.getSecondsIntoMinute(),
        micros,                 label,                     event,
    }) catch return;
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |field_name| {
        const item = @field(value, field_name);
        if (@typeInfo(@TypeOf(item)) == .optional) {
            if (item) |present| logField(&output.writer, field_name, present) catch return;
        } else logField(&output.writer, field_name, item) catch return;
    }
    output.writer.writeByte('\n') catch return;
    std.Io.File.stderr().writeStreamingAll(io, output.written()) catch {};
}
fn logField(writer: *std.Io.Writer, key: []const u8, value: anytype) !void {
    try writer.print(" {s}=", .{key});
    const T = @TypeOf(value);
    switch (@typeInfo(T)) {
        .pointer, .array => try logString(writer, value),
        .int, .comptime_int, .float, .comptime_float => try writer.print("{d}", .{value}),
        .bool => try writer.writeAll(if (value) "true" else "false"),
        .@"struct", .@"union" => {
            if (@hasDecl(T, "format")) try writer.print("{f}", .{value}) else try std.json.Stringify.value(value, .{}, writer);
        },
        else => try std.json.Stringify.value(value, .{}, writer),
    }
}
fn logString(writer: *std.Io.Writer, value: []const u8) !void {
    var quote = value.len == 0;
    for (value) |ch| {
        if (ch <= ' ' or ch == 127 or ch == '"' or ch == '\\' or ch == '=') {
            quote = true;
            break;
        }
    }
    if (quote) try std.json.Stringify.value(value, .{}, writer) else try writer.writeAll(value);
}

test "log strings when empty or unquoted preserve their wire representation" {
    const cases = [_]struct { value: []const u8, expected: []const u8 }{
        .{ .value = "", .expected = "\"\"" },
        .{ .value = "Miner/1.0", .expected = "Miner/1.0" },
        .{ .value = "127.0.0.1:3333", .expected = "127.0.0.1:3333" },
        .{ .value = "矿工", .expected = "矿工" },
    };
    for (cases) |case| {
        var output = std.Io.Writer.Allocating.init(std.testing.allocator);
        defer output.deinit();
        try logString(&output.writer, case.value);
        try std.testing.expectEqualStrings(case.expected, output.written());
    }
}

test "log strings when quote characters occur at either edge preserve JSON encoding" {
    const a = std.testing.allocator;
    for (0..128) |byte| {
        const ch: u8 = @intCast(byte);
        if (ch > ' ' and ch != 127 and ch != '"' and ch != '\\' and ch != '=') continue;
        for ([_]bool{ true, false }) |leading| {
            var text = [_]u8{ 't', 'e', 's', 't' };
            text[if (leading) @as(usize, 0) else 3] = ch;
            const value: []const u8 = &text;
            const expected = try std.json.Stringify.valueAlloc(a, value, .{});
            defer a.free(expected);
            var output = std.Io.Writer.Allocating.init(a);
            defer output.deinit();
            try logString(&output.writer, value);
            try std.testing.expectEqualStrings(expected, output.written());
        }
    }
}

pub const Stream = std.Io.net.Stream;
pub fn tcpNoDelay(stream: Stream) !void {
    if (@import("builtin").os.tag == .windows) return;
    const enabled: c_int = 1;
    try std.posix.setsockopt(stream.socket.handle, std.posix.IPPROTO.TCP, std.posix.TCP.NODELAY, std.mem.asBytes(&enabled));
}
pub fn hostName(host: []const u8) std.Io.net.HostName.ValidateError!std.Io.net.HostName {
    // Docker DNS accepts underscores in container/service labels. Keep Zig's
    // label and length checks, then resolve the original name unchanged.
    var buffer: [std.Io.net.HostName.max_len]u8 = undefined;
    if (host.len > buffer.len) return error.NameTooLong;
    for (host, 0..) |ch, i| buffer[i] = if (ch == '_') 'a' else ch;
    try std.Io.net.HostName.validate(buffer[0..host.len]);
    return .{ .bytes = host };
}
pub fn connect(host: []const u8, port: u16, ms: i64) !Stream {
    if (@import("builtin").os.tag == .windows) return connectBounded(host, port, ms);
    // Zig 0.17.1's Threaded POSIX backend panics when ConnectOptions.timeout
    // is non-none. Leave the connect itself blocking on POSIX; all subsequent
    // handshake and stream I/O still use their explicit deadlines.
    return connectOne(host, port);
}
pub fn connectBounded(host: []const u8, port: u16, ms: i64) !Stream {
    const Result = union(enum) { stream: anyerror!Stream, expired: void };
    var buffer: [2]Result = undefined;
    var select: std.Io.Select(Result) = .init(io, &buffer);
    defer while (select.cancel()) |result| {
        switch (result) {
            .stream => |s| if (s) |opened| close(opened) else |_| {},
            .expired => {},
        }
    };
    try select.concurrent(.stream, connectOne, .{ host, port });
    try select.concurrent(.expired, timer, .{ms});
    return switch (try select.await()) {
        .stream => |s| s,
        .expired => error.Timeout,
    };
}
fn connectOne(host: []const u8, port: u16) anyerror!Stream {
    const options: std.Io.net.IpAddress.ConnectOptions = .{ .mode = .stream, .protocol = .tcp };
    if (std.Io.net.IpAddress.parse(host, port)) |address| {
        if (@import("builtin").os.tag == .windows and address == .ip6) return connectIpv6Windows(address);
        return address.connect(io, options);
    } else |_| {}
    return (try hostName(host)).connect(io, port, options);
}
fn connectIpv6Windows(address: std.Io.net.IpAddress) !Stream {
    const w = std.os.windows;
    const threaded = std.Io.Threaded;
    const local: std.Io.net.IpAddress = .{ .ip6 = .unspecified(0) };
    const socket = try local.bind(io, .{ .mode = .stream, .protocol = .tcp });
    errdefer socket.close(io);
    // Zig 0.17.1's Windows connector maps a firewall/TUN rejection to Unexpected.
    // Keep the native AFD connection cancellable and expose the actual error.
    const Storage = extern struct { reserved: [3]usize = @splat(0), address: threaded.PosixAddress };
    var storage: Storage = .{ .address = undefined };
    const addr_len = threaded.addressToPosix(&address, &storage.address);
    const result = (try io.operate(.{ .device_io_control = .{
        .file = .{ .handle = socket.handle, .flags = .{ .nonblocking = true } },
        .code = w.IOCTL.AFD.CONNECT,
        .in = @as([]const u8, @ptrCast(&storage))[0 .. @offsetOf(Storage, "address") + addr_len],
    } })).device_io_control;
    switch (result.u.Status) {
        .SUCCESS => return .{ .socket = socket },
        .ACCESS_DENIED => return error.AccessDenied,
        .CONNECTION_REFUSED => return error.ConnectionRefused,
        .NETWORK_UNREACHABLE => return error.NetworkUnreachable,
        .HOST_UNREACHABLE => return error.HostUnreachable,
        .CONNECTION_RESET => return error.ConnectionResetByPeer,
        .TIMEOUT, .IO_TIMEOUT => return error.Timeout,
        .INSUFFICIENT_RESOURCES => return error.SystemResources,
        .CANCELLED => return error.Canceled,
        else => |status| return w.unexpectedStatus(status),
    }
}
pub fn read(s: Stream, dest: []u8, ms: i64) !usize {
    if (@import("builtin").os.tag == .windows) return readWindows(s, dest, ms);
    var slices = [_][]u8{dest};
    return (try (try io.operateTimeout(.{ .net_read = .{ .socket_handle = s.socket.handle, .data = &slices } }, timeout(ms))).net_read).data_len;
}
fn readWindows(s: Stream, dest: []u8, ms: i64) !usize {
    const w = std.os.windows;
    // AFD_POLL_INFO with one handle. Polling has no stream side effects;
    // cancelling RECEIVE itself can consume bytes before returning Canceled.
    const Handle = extern struct { handle: w.HANDLE, events: u32, status: w.NTSTATUS };
    const Poll = extern struct { timeout: i64, count: u32, exclusive: u32, handles: [1]Handle };
    var poll: Poll = .{ .timeout = -@as(i64, @intCast(@max(1, ms))) * 10000, .count = 1, .exclusive = 0, .handles = .{.{ .handle = s.socket.handle, .events = 0x39, .status = .SUCCESS }} };
    const result = (try io.operate(.{ .device_io_control = .{
        .file = .{ .handle = s.socket.handle, .flags = .{ .nonblocking = true } },
        .code = w.IOCTL.AFD.POLL,
        .in = std.mem.asBytes(&poll),
        .out = std.mem.asBytes(&poll),
    } })).device_io_control;
    if (result.u.Status == .TIMEOUT or result.u.Status == .IO_TIMEOUT or poll.count == 0 or poll.handles[0].events == 0) return error.Timeout;
    if (result.u.Status != .SUCCESS) return error.ReadFailed;
    // Each stream has one reader. Read readiness remains valid until that
    // reader consumes it; protect the actual receive from cancellation races.
    const protection = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(protection);
    return readOne(s, dest);
}
fn readOne(s: Stream, dest: []u8) anyerror!usize {
    var slices = [_][]u8{dest};
    return s.read(io, &slices);
}
fn writeOne(s: Stream, bytes: []const u8) anyerror!usize {
    return try (try io.operate(.{ .net_write = .{ .socket_handle = s.socket.handle, .data = &.{bytes} } })).net_write;
}
fn timer(ms: i64) void {
    std.Io.sleep(io, .fromMilliseconds(ms), .awake) catch {};
}
test "connect supports a loopback stream endpoint" {
    io = std.testing.io;
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);

    const stream = try connect("127.0.0.1", listener.socket.address.getPort(), 1000);
    defer close(stream);
    try tcpNoDelay(stream);
    const accepted = try listener.accept(io);
    defer close(accepted);
}

test "IPv6 bounded connection when loopback listener exists exchanges bytes" {
    io = std.testing.io;
    const address = try std.Io.net.IpAddress.parse("::1", 0);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    const stream = connectBounded("::1", listener.socket.address.getPort(), 1000) catch |err| {
        if (err == error.AccessDenied) {
            std.debug.print("IPv6 loopback blocked by the host firewall/TUN policy (AccessDenied)\n", .{});
            return error.SkipZigTest;
        }
        return err;
    };
    defer close(stream);
    const accepted = try listener.accept(io);
    defer close(accepted);
    try write(stream, "ping", 1000);
    var bytes: [4]u8 = undefined;
    try readAll(accepted, &bytes, 1000);
    try std.testing.expectEqualStrings("ping", &bytes);
    try write(accepted, "pong", 1000);
    try readAll(stream, &bytes, 1000);
    try std.testing.expectEqualStrings("pong", &bytes);
}

fn deniedWindowsConnect(_: ?*anyopaque, operation: std.Io.Operation) std.Io.Cancelable!std.Io.Operation.Result {
    if (operation == .device_io_control and operation.device_io_control.code == std.os.windows.IOCTL.AFD.CONNECT) {
        return .{ .device_io_control = .{ .u = .{ .Status = .ACCESS_DENIED }, .Information = 0 } };
    }
    return std.testing.io.vtable.operate(std.testing.io.userdata, operation);
}

test "IPv6 connect denied by Windows reports AccessDenied instead of Unexpected" {
    if (@import("builtin").os.tag != .windows) return error.SkipZigTest;
    var table = std.testing.io.vtable.*;
    table.operate = deniedWindowsConnect;
    io = .{ .userdata = std.testing.io.userdata, .vtable = &table };
    defer io = std.testing.io;
    try std.testing.expectError(error.AccessDenied, connectBounded("::1", 1, 1000));
}
/// Zig 0.17 Threaded does not implement concurrent net_read/net_write batches on
/// Windows. Cancel the synchronous operation and join it before reusing buffers.
fn timed(comptime operation: anytype, args: anytype, ms: i64) !usize {
    const Result = union(enum) { value: anyerror!usize, expired: void };
    var buffer: [2]Result = undefined;
    var select: std.Io.Select(Result) = .init(io, &buffer);
    defer select.cancelDiscard();
    try select.concurrent(.value, operation, args);
    try select.concurrent(.expired, timer, .{ms});
    switch (try select.await()) {
        .value => |v| return v,
        .expired => {
            // Cancellation can race with a successful read/write. Those bytes
            // have already moved: discarding the completion loses input (or
            // retries output). Join and inspect it before reporting a timeout.
            while (select.cancel()) |result| switch (result) {
                .value => |value| return value catch |err| return if (err == error.Canceled) error.Timeout else err,
                .expired => {},
            };
            return error.Timeout;
        },
    }
}
fn completeOnCancel(dest: *u8) anyerror!usize {
    std.Io.sleep(io, .fromMilliseconds(5000), .awake) catch {};
    dest.* = 42;
    return 1;
}
test "timed I/O retains a successful completion returned during cancellation" {
    io = std.testing.io;
    var byte: u8 = 0;
    try std.testing.expectEqual(@as(usize, 1), try timed(completeOnCancel, .{&byte}, 1));
    try std.testing.expectEqual(@as(u8, 42), byte);
}
pub fn readAll(s: Stream, dest: []u8, ms: i64) !void {
    const deadline = mono() + ms;
    var pos: usize = 0;
    while (pos < dest.len) {
        const remaining = deadline - mono();
        if (remaining <= 0) return error.Timeout;
        const n = try read(s, dest[pos..], remaining);
        if (n == 0) return error.EndOfStream;
        pos += n;
    }
}
pub fn write(s: Stream, bytes: []const u8, ms: i64) !void {
    const deadline = mono() + ms;
    var pos: usize = 0;
    while (pos < bytes.len) {
        const remaining = deadline - mono();
        if (remaining <= 0) return error.Timeout;
        const n = if (@import("builtin").os.tag == .windows) try timed(writeOne, .{ s, bytes[pos..] }, remaining) else try (try io.operateTimeout(.{ .net_write = .{ .socket_handle = s.socket.handle, .data = &.{bytes[pos..]} } }, timeout(remaining))).net_write;
        if (n == 0) return error.EndOfStream;
        pos += n;
    }
}
pub fn close(s: Stream) void {
    s.close(io);
}
pub fn shutdown(s: Stream) void {
    if (@import("builtin").os.tag != .windows) s.shutdown(io, .both) catch {};
}
