//! ZMTP 3.0 NULL/SUB subscriber for Core's hashblock/rawblock publications.
//! No libzmq runtime dependency; all lengths and multipart boundaries are checked.
const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const p2p = @import("p2p.zig");
const Engine = @import("engine.zig").Engine;
const Config = @import("config.zig").Config;
const Frame = struct { flags: u8, payload: []u8 };
fn validateGreeting(remote: []const u8) !void {
    if (remote.len != 64 or remote[0] != 0xff or remote[9] != 0x7f or remote[10] != 3 or remote[11] > 1 or !std.mem.allEqual(u8, remote[1..8], 0) or remote[8] != 1 or !std.mem.eql(u8, remote[12..16], "NULL") or !std.mem.allEqual(u8, remote[16..32], 0) or remote[32] != 0 or !std.mem.allEqual(u8, remote[33..64], 0)) return error.InvalidZmtpGreeting;
}
fn validateReady(payload: []const u8) !void {
    if (payload.len < 6 or payload.len > 8192 or !std.mem.eql(u8, payload[0..6], "\x05READY")) return error.InvalidZmtpHandshake;
    var cursor: @import("bitcoin.zig").Cursor = .{ .bytes = payload, .pos = 6 };
    var socket_type = false;
    while (cursor.pos < payload.len) {
        const name = try cursor.take(try cursor.byte());
        if (name.len == 0) return error.InvalidZmtpMetadata;
        const length = std.mem.readInt(u32, (try cursor.take(4))[0..4], .big);
        const value = try cursor.take(length);
        if (std.mem.eql(u8, name, "Socket-Type")) {
            if (socket_type or (!std.mem.eql(u8, value, "PUB") and !std.mem.eql(u8, value, "XPUB"))) return error.InvalidZmtpSocketType;
            socket_type = true;
        }
    }
    if (!socket_type) return error.MissingZmtpSocketType;
}
const Multipart = struct {
    part: usize = 0,
    bytes: usize = 0,
    topic: enum { unknown, hashblock, rawblock } = .unknown,
    fn push(m: *Multipart, flags: u8, payload: []const u8) !bool {
        if (flags & ~@as(u8, 3) != 0) return error.InvalidZmtpFrame;
        m.bytes += payload.len;
        if (m.bytes > 4000064 or m.part >= 8) return error.InvalidZmtpMultipart;
        if (m.part == 0) m.topic = if (std.mem.eql(u8, payload, "hashblock")) .hashblock else if (std.mem.eql(u8, payload, "rawblock")) .rawblock else .unknown;
        if (m.topic != .unknown) {
            if (m.part < 2 and flags & 1 == 0) return error.InvalidZmtpMultipart;
            if (m.part == 1 and (if (m.topic == .hashblock) payload.len != 32 else payload.len < 81 or payload.len > 4000000)) return error.InvalidZmtpPayload;
            if (m.part == 2 and (flags & 1 != 0 or payload.len != 4)) return error.InvalidZmtpSequence;
        }
        m.part += 1;
        if (flags & 1 != 0) return false;
        const selected = m.topic != .unknown and m.part == 3;
        m.* = .{};
        return selected;
    }
};
const Listener = struct {
    endpoint: p2p.Endpoint,
    engine: *Engine,
    thread: ?std.Thread = null,
    stopped: std.atomic.Value(bool) = .init(false),
    received: std.atomic.Value(u64) = .init(0),
    fn run(l: *Listener) void {
        while (!l.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            l.session() catch |err| {
                rt.debugLog("ZMQ reconnecting", .{ .endpoint = l.endpoint.text, .reason = @errorName(err) });
            };
            for (0..10) |_| {
                if (l.stopped.load(.acquire) or rt.stopping.load(.acquire)) break;
                rt.sleep(100);
            }
        }
    }
    fn session(l: *Listener) !void {
        const stream = try rt.connect(l.endpoint.host, l.endpoint.port, 3000);
        defer rt.close(stream);
        var greeting: [64]u8 = @splat(0);
        greeting[0] = 0xff;
        greeting[8] = 1;
        greeting[9] = 0x7f;
        greeting[10] = 3;
        @memcpy(greeting[12..16], "NULL");
        try rt.write(stream, &greeting, 3000);
        var remote: [64]u8 = undefined;
        try rt.readAll(stream, &remote, 5000);
        try validateGreeting(&remote);
        const ready = "\x05READY\x0bSocket-Type\x00\x00\x00\x03SUB";
        try send(stream, 4, ready);
        const handshake = try receive(stream, 5000);
        defer rt.alloc.free(handshake.payload);
        if (handshake.flags != 4) return error.InvalidZmtpHandshake;
        try validateReady(handshake.payload);
        try send(stream, 0, "\x01hashblock");
        try send(stream, 0, "\x01rawblock");
        rt.log("ZMQ connected", .{ .endpoint = rt.fmt("tcp://{s}", .{l.endpoint.text}) });
        var multipart: Multipart = .{};
        var notification_hash: btc.Hash = undefined;
        var multipart_started: i64 = 0;
        while (!l.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            if (multipart.part != 0 and rt.mono() - multipart_started > 3000) return error.ZmtpMultipartTimeout;
            const frame = receive(stream, 500) catch |err| {
                if (err == error.Timeout) continue;
                return err;
            };
            defer rt.alloc.free(frame.payload);
            if (frame.flags & 4 != 0) {
                if (frame.flags != 4 or frame.payload.len == 0 or frame.payload.len < 1 + @as(usize, frame.payload[0])) return error.InvalidZmtpCommand;
                if (frame.payload[0] == 4 and std.mem.eql(u8, frame.payload[1..5], "PING")) {
                    if (frame.payload.len < 7 or frame.payload.len > 23) return error.InvalidZmtpPing;
                    const pong = try std.mem.concat(rt.alloc, u8, &.{ "\x04PONG", frame.payload[7..] });
                    defer rt.alloc.free(pong);
                    try send(stream, 4, pong);
                }
                continue;
            }
            if (multipart.part == 0) multipart_started = rt.mono();
            const part = multipart.part;
            const topic = multipart.topic;
            const complete = try multipart.push(frame.flags, frame.payload);
            if (part == 1 and topic != .unknown) {
                if (topic == .hashblock) {
                    // Core publishes hashblock in display order (big endian).
                    @memcpy(&notification_hash, frame.payload[0..32]);
                    std.mem.reverse(u8, &notification_hash);
                } else {
                    notification_hash = btc.hash(frame.payload[0..80]);
                }
            }
            if (complete) {
                _ = l.received.fetchAdd(1, .monotonic);
                l.engine.requestZmqRefresh(notification_hash, topic == .rawblock);
                var displayed = notification_hash;
                std.mem.reverse(u8, &displayed);
                rt.log("ZMQ block notification received", .{
                    .source = if (topic == .hashblock) "zmq_hashblock" else "zmq_rawblock",
                    .hash = rt.fmt("{x}", .{&displayed}),
                });
            }
        }
    }
};
fn send(stream: rt.Stream, flags: u8, payload: []const u8) !void {
    var header: [10]u8 = undefined;
    header[0] = flags;
    const len: usize = if (payload.len <= 255) 2 else 10;
    if (len == 2) header[1] = @intCast(payload.len) else {
        header[0] |= 2;
        std.mem.writeInt(u64, header[1..9], payload.len, .big);
    }
    // Large frames consist of one flag plus eight length bytes.
    try rt.write(stream, header[0..if (len == 2) @as(usize, 2) else 9], 3000);
    try rt.write(stream, payload, 3000);
}
fn receive(stream: rt.Stream, idle_ms: i64) !Frame {
    var first: [1]u8 = undefined;
    try rt.readAll(stream, &first, idle_ms);
    const deadline = rt.mono() + 3000;
    if (first[0] & ~@as(u8, 7) != 0) return error.InvalidZmtpFrame;
    var length: [8]u8 = undefined;
    const size: u64 = if (first[0] & 2 != 0) blk: {
        rt.readAll(stream, &length, @max(1, deadline - rt.mono())) catch |err| return if (err == error.Timeout) error.ZmtpFrameTimeout else err;
        break :blk std.mem.readInt(u64, &length, .big);
    } else blk: {
        rt.readAll(stream, length[0..1], @max(1, deadline - rt.mono())) catch |err| return if (err == error.Timeout) error.ZmtpFrameTimeout else err;
        break :blk length[0];
    };
    if (size > 4000000) return error.ZmtpFrameTooLarge;
    const payload = try rt.alloc.alloc(u8, @intCast(size));
    errdefer rt.alloc.free(payload);
    rt.readAll(stream, payload, @max(1, deadline - rt.mono())) catch |err| return if (err == error.Timeout) error.ZmtpFrameTimeout else err;
    return .{ .flags = first[0], .payload = payload };
}
pub const Subscriber = struct {
    listeners: rt.List(*Listener),
    pub fn init() Subscriber {
        return .{ .listeners = rt.List(*Listener).init(rt.alloc) };
    }
    pub fn start(s: *Subscriber, c: *const Config, engine: *Engine) !void {
        for (c.bitcoind.zmq_block_urls) |url| {
            if (!std.mem.startsWith(u8, url, "tcp://")) return error.InvalidZmqUrl;
            const endpoint = try p2p.Endpoint.parse(url[6..], try c.chain());
            errdefer endpoint.deinit();
            const l = try rt.alloc.create(Listener);
            errdefer rt.alloc.destroy(l);
            l.* = .{ .endpoint = endpoint, .engine = engine };
            try s.listeners.ensureUnusedCapacity(1);
            l.thread = try std.Thread.spawn(.{ .stack_size = 512 * 1024 }, Listener.run, .{l});
            s.listeners.appendAssumeCapacity(l);
        }
    }
    pub fn stop(s: *Subscriber) void {
        for (s.listeners.items) |l| l.stopped.store(true, .release);
        for (s.listeners.items) |l| if (l.thread) |t| {
            t.join();
            l.thread = null;
        };
    }
    pub fn deinit(s: *Subscriber) void {
        for (s.listeners.items) |l| {
            l.endpoint.deinit();
            rt.alloc.destroy(l);
        }
        s.listeners.deinit();
    }
    pub fn received(s: *Subscriber) u64 {
        var count: u64 = 0;
        for (s.listeners.items) |l| count += l.received.load(.monotonic);
        return count;
    }
};

test "ZMTP validates NULL greeting and PUB metadata including duplicate lengths" {
    var greeting: [64]u8 = @splat(0);
    greeting[0] = 0xff;
    greeting[8] = 1;
    greeting[9] = 0x7f;
    greeting[10] = 3;
    @memcpy(greeting[12..16], "NULL");
    try validateGreeting(&greeting);
    greeting[20] = 1;
    try std.testing.expectError(error.InvalidZmtpGreeting, validateGreeting(&greeting));
    const ready = "\x05READY\x0bSocket-Type\x00\x00\x00\x03PUB";
    try validateReady(ready);
    try std.testing.expectError(error.MissingZmtpSocketType, validateReady("\x05READY"));
    try std.testing.expectError(error.Truncated, validateReady(ready[0 .. ready.len - 1]));
    try std.testing.expectError(error.InvalidZmtpSocketType, validateReady("\x05READY\x0bSocket-Type\x00\x00\x00\x03SUB"));
    try std.testing.expectError(error.InvalidZmtpSocketType, validateReady(ready ++ "\x0bSocket-Type\x00\x00\x00\x03PUB"));
}
test "ZMTP distinguishes topic payload lengths sequence and bounded unknown multipart" {
    var m: Multipart = .{};
    try std.testing.expect(!try m.push(1, "hashblock"));
    try std.testing.expect(!try m.push(1, &@as([32]u8, @splat(0))));
    try std.testing.expect(try m.push(0, &.{ 1, 0, 0, 0 }));
    _ = try m.push(1, "rawblock");
    try std.testing.expectError(error.InvalidZmtpPayload, m.push(1, &@as([32]u8, @splat(0))));
    m = .{};
    _ = try m.push(1, "hashblock");
    _ = try m.push(1, &@as([32]u8, @splat(0)));
    try std.testing.expectError(error.InvalidZmtpSequence, m.push(1, &.{ 0, 0, 0, 0 }));
    m = .{};
    for (0..8) |_| try std.testing.expect(!try m.push(1, "unknown"));
    try std.testing.expectError(error.InvalidZmtpMultipart, m.push(0, "tail"));
    m = .{};
    _ = try m.push(1, "other");
    try std.testing.expect(!try m.push(0, "ignored"));
    _ = try m.push(1, "rawblock");
    _ = try m.push(1, &@as([81]u8, @splat(0)));
    try std.testing.expect(try m.push(0, &.{ 0, 0, 0, 0 }));
}
