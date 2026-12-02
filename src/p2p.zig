const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Network = @import("address.zig").Network;
const Engine = @import("engine.zig").Engine;
const Label = @import("metrics.zig").Label;
const discovery_timeout_ms: i64 = 8000;

fn peerStartHeight(payload: []const u8) ?i32 {
    var cursor: btc.Cursor = .{ .bytes = payload, .pos = 80 };
    const agent_len = cursor.compact() catch return null;
    if (agent_len > payload.len) return null;
    _ = cursor.take(@intCast(agent_len)) catch return null;
    const height = cursor.take(4) catch return null;
    return std.mem.readInt(i32, height[0..4], .little);
}

pub const Endpoint = struct {
    host: []const u8,
    port: u16,
    text: []const u8,
    pub fn deinit(e: Endpoint) void {
        rt.alloc.free(e.host);
        rt.alloc.free(e.text);
    }
    pub fn parse(text: []const u8, network: Network) !Endpoint {
        const trimmed = std.mem.trim(u8, text, " \r\n\t");
        if (trimmed.len == 0 or trimmed.len > 300) return error.InvalidPeerEndpoint;
        for (trimmed) |ch| if (ch <= 32 or ch >= 127 or ch == '/' or ch == ',' or ch == '@' or ch == '\\') return error.InvalidPeerEndpoint;
        var host = trimmed;
        var port: u16 = switch (network) {
            .mainnet => 8333,
            .testnet => 18333,
            .regtest => 18444,
        };
        if (trimmed[0] == '[') {
            const end = std.mem.indexOfScalar(u8, trimmed, ']') orelse return error.InvalidPeerEndpoint;
            host = trimmed[1..end];
            if (end + 1 < trimmed.len) {
                if (trimmed[end + 1] != ':') return error.InvalidPeerEndpoint;
                port = try std.fmt.parseInt(u16, trimmed[end + 2 ..], 10);
            }
            _ = try std.Io.net.IpAddress.parseIp6(host, port);
        } else if (std.mem.indexOfScalar(u8, trimmed, ':')) |colon| {
            if (std.mem.indexOfScalar(u8, trimmed[colon + 1 ..], ':') != null) return error.BracketIpv6Required;
            host = trimmed[0..colon];
            port = try std.fmt.parseInt(u16, trimmed[colon + 1 ..], 10);
        }
        if (port == 0 or host.len == 0 or host.len > 253) return error.InvalidPeerEndpoint;
        const owned = try rt.alloc.dupe(u8, host);
        errdefer rt.alloc.free(owned);
        for (owned) |*ch| ch.* = std.ascii.toLower(ch.*);
        const ip = std.Io.net.IpAddress.parse(owned, port) catch null;
        if (ip == null) _ = try rt.hostName(owned);
        const canonical = if (ip) |address| try std.fmt.allocPrint(rt.alloc, "{f}", .{address}) else try std.fmt.allocPrint(rt.alloc, "{s}:{d}", .{ owned, port });
        errdefer rt.alloc.free(canonical);
        if (canonical.len > 256) return error.InvalidPeerEndpoint;
        return .{ .host = owned, .port = port, .text = canonical };
    }
};
pub fn magic(network: Network) u32 {
    return switch (network) {
        .mainnet => 0xd9b4bef9,
        .testnet => 0x0709110b,
        .regtest => 0xdab5bffa,
    };
}
pub fn frame(a: std.mem.Allocator, network: Network, cmd: []const u8, payload: []const u8) ![]u8 {
    if (cmd.len == 0 or cmd.len > 12 or payload.len > 4000000) return error.InvalidP2pMessage;
    const out = try a.alloc(u8, 24 + payload.len);
    @memset(out[0..24], 0);
    std.mem.writeInt(u32, out[0..4], magic(network), .little);
    @memcpy(out[4..][0..cmd.len], cmd);
    std.mem.writeInt(u32, out[16..20], @intCast(payload.len), .little);
    const checksum = btc.hash(payload);
    @memcpy(out[20..24], checksum[0..4]);
    @memcpy(out[24..], payload);
    return out;
}
pub fn command(header: []const u8, network: Network) ![]const u8 {
    if (header.len != 24 or std.mem.readInt(u32, header[0..4], .little) != magic(network)) return error.P2pMagicMismatch;
    const bytes = header[4..16];
    const len = std.mem.indexOfScalar(u8, bytes, 0) orelse 12;
    if (len == 0 or std.mem.readInt(u32, header[16..20], .little) > 4000000) return error.InvalidP2pMessage;
    for (bytes[0..len]) |ch| if (ch < 0x20 or ch > 0x7e) return error.InvalidP2pCommand;
    for (bytes[len..]) |ch| if (ch != 0) return error.InvalidP2pCommand;
    return bytes[0..len];
}
pub fn checksumValid(header: []const u8, payload: []const u8) bool {
    const check = btc.hash(payload);
    return std.mem.eql(u8, header[20..24], check[0..4]);
}
pub const Candidate = struct { peer: Label, time_ms: i64 };

pub fn loopbackIp(address: std.Io.net.IpAddress) bool {
    return switch (address) {
        .ip4 => |ip| ip.bytes[0] == 127,
        .ip6 => |ip| std.mem.allEqual(u8, ip.bytes[0..15], 0) and ip.bytes[15] == 1,
    };
}

pub fn publicIp(address: std.Io.net.IpAddress) bool {
    switch (address) {
        .ip4 => |ip| {
            const b = ip.bytes;
            if (b[0] == 0 or b[0] == 10 or b[0] == 127 or b[0] >= 224 or (b[0] == 100 and b[1] >= 64 and b[1] < 128) or (b[0] == 169 and b[1] == 254) or (b[0] == 172 and b[1] >= 16 and b[1] <= 31) or (b[0] == 192 and (b[1] == 168 or (b[1] == 0 and (b[2] == 0 or b[2] == 2)))) or (b[0] == 198 and (b[1] == 18 or b[1] == 19 or (b[1] == 51 and b[2] == 100))) or (b[0] == 203 and b[1] == 0 and b[2] == 113)) return false;
            return true;
        },
        .ip6 => |ip| {
            // Only globally routable unicast. Excludes mapped, local and documentation ranges.
            const b = ip.bytes;
            return b[0] & 0xe0 == 0x20 and
                !(b[0] == 0x20 and b[1] == 1 and b[2] == 0x0d and b[3] == 0xb8) and
                !(b[0] == 0x3f and b[1] == 0xff and b[2] & 0xf0 == 0);
        },
    }
}
/// Validates the complete addr/addrv2 message before exposing any records.
fn addressesInScope(a: std.mem.Allocator, cmd: []const u8, payload: []const u8, now: i64, local_only: bool) ![]Candidate {
    const v2 = std.mem.eql(u8, cmd, "addrv2");
    if (!v2 and !std.mem.eql(u8, cmd, "addr")) return error.InvalidAddressMessage;
    var cursor: btc.Cursor = .{ .bytes = payload };
    const count = try cursor.compact();
    if (count > 1000) return error.TooManyAddresses;
    var list = rt.List(Candidate).init(a);
    errdefer list.deinit();
    for (0..@intCast(count)) |_| {
        var time: i64 = @as(i64, std.mem.readInt(u32, (try cursor.take(4))[0..4], .little)) * 1000;
        var services: u64 = 0;
        var ip: ?std.Io.net.IpAddress = null;
        if (v2) {
            services = try cursor.compact();
            const network = try cursor.byte();
            const len = try cursor.compact();
            if (len > 512) return error.InvalidAddressLength;
            const data = try cursor.take(@intCast(len));
            if ((network == 1 and len != 4) or (network == 2 and len != 16)) return error.InvalidAddressLength;
            if (network == 1) {
                var b: [4]u8 = undefined;
                @memcpy(&b, data);
                ip = .{ .ip4 = .{ .bytes = b, .port = 0 } };
            }
            if (network == 2) {
                var b: [16]u8 = undefined;
                @memcpy(&b, data);
                ip = .{ .ip6 = .{ .bytes = b, .port = 0, .interface = .none } };
            }
        } else {
            services = std.mem.readInt(u64, (try cursor.take(8))[0..8], .little);
            const data = try cursor.take(16);
            if (std.mem.eql(u8, data[0..12], &.{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff })) {
                var b: [4]u8 = undefined;
                @memcpy(&b, data[12..16]);
                ip = .{ .ip4 = .{ .bytes = b, .port = 0 } };
            } else {
                var b: [16]u8 = undefined;
                @memcpy(&b, data);
                ip = .{ .ip6 = .{ .bytes = b, .port = 0, .interface = .none } };
            }
        }
        const port = std.mem.readInt(u16, (try cursor.take(2))[0..2], .big);
        if (ip) |*address| {
            if (port == 0 or services & 1025 == 0 or services & 8 == 0 or !(if (local_only) loopbackIp(address.*) else publicIp(address.*))) continue;
            if (time == 0 or time > now + 600000) time = now - 5 * 86400000;
            if (time < now - 30 * 86400000) continue;
            address.setPort(port);
            const text = try std.fmt.allocPrint(a, "{f}", .{address.*});
            defer a.free(text);
            var duplicate = false;
            for (list.items) |*old| {
                if (std.mem.eql(u8, old.peer.text(), text)) {
                    old.time_ms = @max(time, old.time_ms);
                    duplicate = true;
                    break;
                }
            }
            if (!duplicate) try list.append(.{ .peer = Label.init(text), .time_ms = time });
        }
    }
    if (cursor.pos != payload.len) return error.TrailingBytes;
    return list.toOwnedSlice();
}

pub const retry_limit_ms: i64 = 60000;
pub const Snapshot = struct {
    peer: []const u8,
    peerId: []const u8,
    isManaged: bool,
    isConfigured: bool,
    isAuto: bool,
    isActive: bool,
    state: []const u8,
    tcpPingMs: ?f64,
    connectionLatencyMs: ?f64,
    pingSamples: u32,
    probeError: []const u8,
    lastProbeMs: i64,
    probing: bool,
    fastBlockCount: u64,
    connectionCount: u64,
    reconnectCount: u64,
    firstConnectedMs: i64,
    connectedSinceMs: i64,
    lastConnectedMs: i64,
    lastError: []const u8,
    lastFastBlockMs: i64,
    autoSelectedMs: i64,
    fixedSinceMs: i64,
    fastRank: usize = 0,
};
pub const Peer = struct {
    endpoint: Endpoint,
    network: Network,
    engine: *Engine,
    mutex: rt.Mutex = .{},
    stopped: std.atomic.Value(bool) = .init(false),
    finished: std.atomic.Value(bool) = .init(false),
    instance: u64 = 0,
    stream: ?rt.Stream = null,
    thread: ?std.Thread = null,
    configured: bool = false,
    fixed: bool = false,
    automatic: bool = false,
    state: Label = Label.init("idle"),
    last_error: Label = .{},
    latency: ?f64 = null,
    connection_latency: ?f64 = null,
    ping_samples: u32 = 0,
    probe_error: Label = .{},
    probe_attempted: bool = false,
    last_probe: i64 = 0,
    probing: bool = false,
    attempts: u64 = 0,
    retry_started_mono: i64 = 0,
    ready_since_mono: i64 = 0,
    connections: u64 = 0,
    wins: u64 = 0,
    last_win: i64 = 0,
    first_connected: i64 = 0,
    connected_since: i64 = 0,
    last_connected: i64 = 0,
    selected_ms: i64 = 0,
    fixed_since: i64 = 0,
    local_discovery: bool = false,
    header_locator: ?btc.Hash = null,
    pub fn init(endpoint: Endpoint, network: Network, engine: *Engine) Peer {
        return .{ .endpoint = endpoint, .network = network, .engine = engine };
    }
    pub fn start(p: *Peer) !void {
        p.thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, run, .{p});
    }
    pub fn stop(p: *Peer) void {
        p.stopped.store(true, .release);
        p.mutex.lock();
        defer p.mutex.unlock();
        if (p.stream) |s| rt.shutdown(s);
    }
    pub fn join(p: *Peer) void {
        if (p.thread) |thread| {
            thread.join();
            p.thread = null;
        }
    }
    pub fn deinit(p: *Peer) void {
        p.endpoint.deinit();
    }
    fn stateChange(p: *Peer, state: []const u8, err: []const u8) void {
        p.mutex.lock();
        defer p.mutex.unlock();
        const now = rt.mono();
        if (std.mem.eql(u8, state, "connecting")) {
            p.attempts += 1;
            if (p.retry_started_mono == 0) p.retry_started_mono = now;
        }
        if (std.mem.eql(u8, state, "ready")) {
            p.ready_since_mono = now;
            p.connected_since = rt.now();
        } else if (std.mem.eql(u8, p.state.text(), "ready")) {
            if (p.ready_since_mono > 0 and now - p.ready_since_mono >= retry_limit_ms) p.retry_started_mono = now;
            p.ready_since_mono = 0;
        }
        p.state = Label.init(state);
        p.last_error = Label.init(err);
    }
    pub fn retryExpired(p: *Peer, now: i64) bool {
        p.mutex.lock();
        defer p.mutex.unlock();
        return !p.configured and !std.mem.eql(u8, p.state.text(), "ready") and p.retry_started_mono > 0 and now - p.retry_started_mono >= retry_limit_ms;
    }
    pub fn snapshot(p: *Peer, a: std.mem.Allocator) !Snapshot {
        p.mutex.lock();
        defer p.mutex.unlock();
        return .{
            .peer = try a.dupe(u8, p.endpoint.text),
            .peerId = try p.engine.activity.peerId(a, p.endpoint.text),
            .isManaged = p.fixed,
            .isConfigured = p.configured,
            .isAuto = p.automatic,
            .isActive = std.mem.eql(u8, p.state.text(), "ready"),
            .state = try a.dupe(u8, p.state.text()),
            .tcpPingMs = if (p.last_probe == 0) p.connection_latency else p.latency,
            .connectionLatencyMs = p.connection_latency,
            .pingSamples = p.ping_samples,
            .probeError = try a.dupe(u8, p.probe_error.text()),
            .lastProbeMs = p.last_probe,
            .probing = p.probing,
            .fastBlockCount = p.wins,
            .connectionCount = p.connections,
            .reconnectCount = p.attempts -| 1,
            .firstConnectedMs = p.first_connected,
            .connectedSinceMs = p.connected_since,
            .lastConnectedMs = p.last_connected,
            .lastError = try a.dupe(u8, p.last_error.text()),
            .lastFastBlockMs = p.last_win,
            .autoSelectedMs = p.selected_ms,
            .fixedSinceMs = p.fixed_since,
        };
    }
    fn run(p: *Peer) void {
        defer p.finished.store(true, .release);
        while (!p.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            p.stateChange("connecting", "");
            rt.debugLog("p2p fast peer connecting", .{ .peer = p.endpoint.text });
            p.session(false, null) catch |err| {
                p.stateChange("failed", @errorName(err));
                rt.debugLog("p2p session failed", .{ .peer = p.endpoint.text, .reason = @errorName(err) });
            };
            for (0..30) |_| {
                if (p.stopped.load(.acquire) or rt.stopping.load(.acquire)) break;
                rt.sleep(100);
            }
        }
        p.stateChange("stopped", "");
    }
    fn send(p: *Peer, stream: rt.Stream, cmd: []const u8, payload: []const u8) !void {
        const bytes = try frame(rt.alloc, p.network, cmd, payload);
        defer rt.alloc.free(bytes);
        try rt.write(stream, bytes, 3000);
    }
    fn version(p: *Peer, stream: rt.Stream) !void {
        var payload: [256]u8 = @splat(0);
        std.mem.writeInt(u32, payload[0..4], 70016, .little);
        std.mem.writeInt(u64, payload[4..12], 1033, .little);
        std.mem.writeInt(i64, payload[12..20], @divFloor(rt.now(), 1000), .little);
        payload[38] = 0xff;
        payload[39] = 0xff;
        payload[40] = 127;
        payload[43] = 1;
        std.mem.writeInt(u16, payload[44..46], p.endpoint.port, .big);
        payload[64] = 0xff;
        payload[65] = 0xff;
        payload[66] = 127;
        payload[69] = 1;
        rt.io.random(payload[72..80]);
        const agent = "/ZigSolo:0.1.0/";
        payload[80] = agent.len;
        @memcpy(payload[81..][0..agent.len], agent);
        const height = p.engine.snapshot().height;
        std.mem.writeInt(u32, payload[81 + agent.len ..][0..4], height -| 1, .little);
        try p.send(stream, "version", payload[0 .. 86 + agent.len]);
    }
    fn requestHeaders(p: *Peer, stream: rt.Stream) !void {
        var payload: [69]u8 = @splat(0);
        std.mem.writeInt(u32, payload[0..4], 70016, .little);
        payload[4] = 1;
        if (p.header_locator == null) {
            if (p.engine.acquire()) |j| {
                defer j.release();
                p.header_locator = j.prev;
            }
        }
        // Keep the last observed P2P header as locator. A newer RPC tip must
        // not cause getheaders to skip the announcement we are trying to read.
        if (p.header_locator) |hash| @memcpy(payload[5..37], &hash);
        try p.send(stream, "getheaders", &payload);
    }
    pub fn discover(p: *Peer) ![]Candidate {
        var list = rt.List(Candidate).init(rt.alloc);
        errdefer list.deinit();
        try p.session(true, &list);
        return list.toOwnedSlice();
    }
    fn session(p: *Peer, discovery: bool, found: ?*rt.List(Candidate)) !void {
        const started = rt.mono();
        const tcp_started = std.Io.Timestamp.now(rt.io, .awake).nanoseconds;
        const stream = try rt.connectBounded(p.endpoint.host, p.endpoint.port, 5000);
        rt.tcpNoDelay(stream) catch |err| {
            rt.close(stream);
            return err;
        };
        p.mutex.lock();
        if (p.stopped.load(.acquire) or rt.stopping.load(.acquire)) {
            p.mutex.unlock();
            rt.close(stream);
            return error.Canceled;
        }
        defer {
            p.mutex.lock();
            p.stream = null;
            p.connected_since = 0;
            p.mutex.unlock();
            rt.close(stream);
        }
        p.stream = stream;
        const elapsed: f64 = @floatFromInt(std.Io.Timestamp.now(rt.io, .awake).nanoseconds - tcp_started);
        p.connection_latency = elapsed / 1_000_000.0;
        p.connections += 1;
        const connected = rt.now();
        p.last_connected = connected;
        if (p.first_connected == 0) p.first_connected = connected;
        p.mutex.unlock();
        try p.version(stream);
        var buffer = rt.List(u8).init(rt.alloc);
        defer buffer.deinit();
        var scratch: [32768]u8 = undefined;
        var got_version = false;
        var start_height: ?i32 = null;
        var ready = false;
        var last_request: i64 = 0;
        var headers_pending = false;
        var discovery_messages: usize = 0;
        var discard_remaining: usize = 0;
        p.header_locator = null;
        while (!p.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            if (!ready and rt.mono() - started > 15000) return error.P2pHandshakeTimeout;
            if (discovery and rt.mono() - started > discovery_timeout_ms) {
                if (ready and found.?.items.len > 0) return;
                return error.P2pHandshakeTimeout;
            }
            if (headers_pending and rt.mono() - last_request >= 200) {
                try p.requestHeaders(stream);
                last_request = rt.mono();
                headers_pending = false;
            }
            const wait_ms = if (headers_pending) @max(1, @min(500, 200 - (rt.mono() - last_request))) else 500;
            const n = rt.read(stream, &scratch, wait_ms) catch |err| {
                if (err == error.Timeout) continue;
                return err;
            };
            if (n == 0) return error.EndOfStream;
            var input_offset: usize = 0;
            if (discard_remaining > 0) {
                const discarded = @min(discard_remaining, n);
                discard_remaining -= discarded;
                input_offset = discarded;
                if (discard_remaining > 0) continue;
            }
            if (input_offset < n) {
                const remaining = n - input_offset;
                if (buffer.items.len + remaining > 4032768) return error.P2pMessageTooLarge;
                try buffer.appendSlice(scratch[input_offset..n]);
            }
            var offset: usize = 0;
            while (buffer.items.len - offset >= 24) {
                const head = buffer.items[offset..][0..24];
                const cmd = try command(head, p.network);
                const length = std.mem.readInt(u32, head[16..20], .little);
                const available = buffer.items.len - offset - 24;
                const early_block = ready and !discovery and
                    ((std.mem.eql(u8, cmd, "block") or std.mem.eql(u8, cmd, "cmpctblock")) and length >= 80);
                if (early_block and available >= 80) {
                    var header: [80]u8 = undefined;
                    @memcpy(&header, buffer.items[offset + 24 ..][0..80]);
                    try p.announce(header);
                    discard_remaining = discardFramePayloadRemainder(&buffer, offset, length, 80);
                    offset = 0;
                    if (discard_remaining > 0) break;
                    continue;
                }
                if (ready and !discovery and std.mem.eql(u8, cmd, "headers")) {
                    const payload_available = @min(available, @as(usize, length));
                    const partial_payload = buffer.items[offset + 24 ..][0..payload_available];
                    if (firstHeadersHeader(partial_payload)) |early| {
                        try p.announce(early.header);
                        discard_remaining = discardFramePayloadRemainder(&buffer, offset, length, early.prefix_len);
                        offset = 0;
                        if (discard_remaining > 0) break;
                        continue;
                    }
                }
                if (available < @as(usize, length)) break;
                const payload = buffer.items[offset + 24 ..][0..length];
                if (!checksumValid(head, payload)) return error.P2pChecksumMismatch;
                if (discovery) {
                    discovery_messages += 1;
                    if (discovery_messages > 64) return error.TooManyDiscoveryMessages;
                }
                if (std.mem.eql(u8, cmd, "version")) {
                    if (got_version or payload.len < 85 or std.mem.readInt(i32, payload[0..4], .little) < 70015) return error.InvalidPeerVersion;
                    got_version = true;
                    start_height = peerStartHeight(payload);
                    try p.send(stream, "wtxidrelay", "");
                    try p.send(stream, "sendaddrv2", "");
                    try p.send(stream, "verack", "");
                } else if (std.mem.eql(u8, cmd, "verack")) {
                    if (!got_version or ready or payload.len != 0) return error.InvalidHandshake;
                    ready = true;
                    if (discovery) {
                        try p.send(stream, "getaddr", "");
                    } else {
                        try p.send(stream, "sendheaders", "");
                        var compact: [9]u8 = @splat(0);
                        compact[0] = 1;
                        compact[1] = 2;
                        try p.send(stream, "sendcmpct", &compact);
                        try p.requestHeaders(stream);
                        last_request = rt.mono();
                        p.stateChange("ready", "");
                        rt.debugLog("p2p fast peer ready", .{ .peer = p.endpoint.text, .start_height = start_height });
                    }
                } else if (std.mem.eql(u8, cmd, "ping")) {
                    if (payload.len != 8) return error.InvalidPing;
                    try p.send(stream, "pong", payload);
                } else if (ready and discovery and (std.mem.eql(u8, cmd, "addr") or std.mem.eql(u8, cmd, "addrv2"))) {
                    const candidates = try addressesInScope(rt.alloc, cmd, payload, rt.now(), p.local_discovery and p.network == .regtest);
                    defer rt.alloc.free(candidates);
                    for (candidates) |candidate| {
                        var duplicate = false;
                        for (found.?.items) |old| if (std.mem.eql(u8, old.peer.text(), candidate.peer.text())) {
                            duplicate = true;
                            break;
                        };
                        if (!duplicate and found.?.items.len < 1000) try found.?.append(candidate);
                    }
                    // A single address can be the peer's self announcement,
                    // preceding its full getaddr response on the same socket.
                    var count: btc.Cursor = .{ .bytes = payload };
                    if (try count.compact() != 1 or found.?.items.len >= 1000) return;
                } else if (ready and !discovery and std.mem.eql(u8, cmd, "headers")) {
                    try p.headers(payload);
                } else if (ready and !discovery and std.mem.eql(u8, cmd, "cmpctblock")) {
                    _ = try compactHeader(payload);
                } else if (ready and !discovery and std.mem.eql(u8, cmd, "inv")) {
                    if (try blockInventory(payload)) headers_pending = true;
                }
                offset += 24 + length;
            }
            if (offset > 0) {
                std.mem.copyForwards(u8, buffer.items[0 .. buffer.items.len - offset], buffer.items[offset..]);
                buffer.shrinkRetainingCapacity(buffer.items.len - offset);
            }
        }
    }
    fn headers(p: *Peer, payload: []const u8) !void {
        var cursor: btc.Cursor = .{ .bytes = payload };
        const count = try cursor.compact();
        if (count > 2000) return error.TooManyHeaders;
        const items = try rt.alloc.alloc([80]u8, @intCast(count));
        defer rt.alloc.free(items);
        for (items) |*h| {
            @memcpy(h, try cursor.take(80));
            if (try cursor.compact() != 0) return error.InvalidHeaderTransactionCount;
        }
        if (cursor.pos != payload.len) return error.TrailingBytes;
        for (items) |h| try p.announce(h);
    }
    fn announce(p: *Peer, h: [80]u8) !void {
        if (p.stopped.load(.acquire) or rt.stopping.load(.acquire)) return;
        const result = try p.engine.fastHeader(h, p.endpoint.text);
        if (result.published) {
            p.mutex.lock();
            p.wins += 1;
            p.last_win = rt.now();
            p.mutex.unlock();
        }
        if (p.engine.activity.contains(result.hash)) p.header_locator = result.hash;
    }
};
const EarlyHeader = struct { header: [80]u8, prefix_len: usize };
fn firstHeadersHeader(payload: []const u8) ?EarlyHeader {
    var cursor: btc.Cursor = .{ .bytes = payload };
    const count = cursor.compact() catch return null;
    if (count == 0 or count > 2000) return null;
    const bytes = cursor.take(80) catch return null;
    var header: [80]u8 = undefined;
    @memcpy(&header, bytes);
    return .{ .header = header, .prefix_len = cursor.pos };
}
fn discardFramePayloadRemainder(buffer: *rt.List(u8), offset: usize, length: usize, prefix_len: usize) usize {
    std.debug.assert(prefix_len <= length);
    const prefix_end = offset + 24 + prefix_len;
    std.debug.assert(prefix_end <= buffer.items.len);
    const body_len = length - prefix_len;
    const buffered_after_prefix = buffer.items.len - prefix_end;
    const discarded = @min(body_len, buffered_after_prefix);
    const tail_start = prefix_end + discarded;
    const tail_len = buffer.items.len - tail_start;
    std.mem.copyForwards(u8, buffer.items[0..tail_len], buffer.items[tail_start..]);
    buffer.shrinkRetainingCapacity(tail_len);
    return body_len - discarded;
}
/// Validate every BIP152 differential index and complete prefilled transaction.
pub fn compactHeader(payload: []const u8) ![80]u8 {
    if (payload.len < 90) return error.TruncatedCompactBlock;
    var cursor: btc.Cursor = .{ .bytes = payload, .pos = 88 };
    const short_ids = try cursor.compact();
    if (short_ids > 100000) return error.InvalidCompactBlock;
    _ = try cursor.take(@intCast(short_ids * 6));
    const prefilled = try cursor.compact();
    if (prefilled == 0 or prefilled > 100000 or short_ids + prefilled > 100000) return error.InvalidCompactBlock;
    var next: u64 = 0;
    for (0..@intCast(prefilled)) |i| {
        const delta = try cursor.compact();
        if (delta >= short_ids + prefilled - next) return error.InvalidCompactBlockIndex;
        const index = next + delta;
        if (i == 0 and index != 0) return error.MissingCompactCoinbase;
        next = index + 1;
        const info = try btc.transactionPrefix(payload[cursor.pos..]);
        const tx = try cursor.take(info.size);
        if (i == 0) {
            var coinbase: btc.Cursor = .{ .bytes = tx, .pos = if (info.witness) 6 else 4 };
            if (try coinbase.compact() != 1) return error.InvalidCompactCoinbase;
            const prevout = try coinbase.take(36);
            if (!std.mem.allEqual(u8, prevout[0..32], 0) or !std.mem.allEqual(u8, prevout[32..36], 0xff)) return error.InvalidCompactCoinbase;
            const script_len = try coinbase.compact();
            if (script_len < 2 or script_len > 100) return error.InvalidCompactCoinbase;
        }
    }
    if (cursor.pos != payload.len) return error.TrailingBytes;
    var header: [80]u8 = undefined;
    @memcpy(&header, payload[0..80]);
    return header;
}
pub fn blockInventory(payload: []const u8) !bool {
    var cursor: btc.Cursor = .{ .bytes = payload };
    const count = try cursor.compact();
    if (count > 50000) return error.TooManyInventoryEntries;
    var has_block = false;
    for (0..@intCast(count)) |_| {
        const kind = std.mem.readInt(u32, (try cursor.take(4))[0..4], .little) & 0x3fffffff;
        _ = try cursor.take(32);
        has_block = has_block or kind == 2 or kind == 4;
    }
    if (cursor.pos != payload.len) return error.TrailingBytes;
    return has_block;
}

test "P2P framing verifies magic, checksum and command padding" {
    const a = std.testing.allocator;
    const bytes = try frame(a, .regtest, "ping", "12345678");
    defer a.free(bytes);
    try std.testing.expectEqualStrings("ping", try command(bytes[0..24], .regtest));
    try std.testing.expect(checksumValid(bytes[0..24], bytes[24..]));
    try std.testing.expectError(error.P2pMagicMismatch, command(bytes[0..24], .mainnet));
    bytes[9] = 'x';
    try std.testing.expectError(error.InvalidP2pCommand, command(bytes[0..24], .regtest));
}

test "headers fast path accepts the first complete 80-byte header before its transaction count" {
    var payload: [81]u8 = undefined;
    payload[0] = 1;
    for (payload[1..], 0..) |*byte, i| byte.* = @truncate(i);
    const early = firstHeadersHeader(&payload).?;
    try std.testing.expectEqualSlices(u8, payload[1..], &early.header);
    try std.testing.expectEqual(@as(usize, 81), early.prefix_len);
    try std.testing.expect(firstHeadersHeader(payload[0..80]) == null);
}

test "headers fast path ignores empty, oversized and noncanonical counts" {
    var payload: [83]u8 = @splat(0);
    try std.testing.expect(firstHeadersHeader(&payload) == null);
    payload[0] = 0xfd;
    std.mem.writeInt(u16, payload[1..3], 2001, .little);
    try std.testing.expect(firstHeadersHeader(&payload) == null);
    std.mem.writeInt(u16, payload[1..3], 1, .little);
    try std.testing.expect(firstHeadersHeader(&payload) == null);
}

test "P2P fast frame draining preserves following frames and bounds retained data" {
    var coalesced = rt.List(u8).init(std.testing.allocator);
    defer coalesced.deinit();
    var bytes: [24 + 83 + 4]u8 = @splat(0);
    @memset(bytes[24 + 80 .. 24 + 83], 1);
    @memset(bytes[24 + 83 ..], 2);
    try coalesced.appendSlice(&bytes);
    try std.testing.expectEqual(@as(usize, 0), discardFramePayloadRemainder(&coalesced, 0, 83, 80));
    try std.testing.expectEqualSlices(u8, bytes[24 + 83 ..], coalesced.items);

    var partial = rt.List(u8).init(std.testing.allocator);
    defer partial.deinit();
    const prefix: [24 + 80 + 3]u8 = @splat(0);
    try partial.appendSlice(&prefix);
    try std.testing.expectEqual(@as(usize, 7), discardFramePayloadRemainder(&partial, 0, 90, 80));
    try std.testing.expectEqual(@as(usize, 0), partial.items.len);
}
test "discovery rejects malformed tails and filters private addresses" {
    const a = std.testing.allocator;
    var bytes: [31]u8 = @splat(0);
    bytes[0] = 1;
    std.mem.writeInt(u32, bytes[1..5], 1795889000, .little);
    std.mem.writeInt(u64, bytes[5..13], 9, .little);
    @memcpy(bytes[13..25], &[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff });
    @memcpy(bytes[25..29], &[_]u8{ 8, 8, 8, 8 });
    std.mem.writeInt(u16, bytes[29..31], 8333, .big);
    const list = try addressesInScope(a, "addr", &bytes, 1795889000000, false);
    defer a.free(list);
    try std.testing.expectEqual(@as(usize, 1), list.len);
    bytes[25] = 127;
    const filtered = try addressesInScope(a, "addr", &bytes, 1795889000000, false);
    defer a.free(filtered);
    try std.testing.expectEqual(@as(usize, 0), filtered.len);
    try std.testing.expectError(error.Truncated, addressesInScope(a, "addr", bytes[0..30], 1795889000000, false));
}

test "discovery filters the IPv6 documentation prefix and keeps global IPv6" {
    const a = std.testing.allocator;
    var bytes: [31]u8 = @splat(0);
    bytes[0] = 1;
    std.mem.writeInt(u32, bytes[1..5], 1795889000, .little);
    std.mem.writeInt(u64, bytes[5..13], 9, .little);
    std.mem.writeInt(u16, bytes[29..31], 8333, .big);

    for ([_][]const u8{ "3fff::1", "3fff:f::1" }) |text| {
        const ip = try std.Io.net.IpAddress.parse(text, 0);
        @memcpy(bytes[13..29], &ip.ip6.bytes);
        const filtered = try addressesInScope(a, "addr", &bytes, 1795889000000, false);
        defer a.free(filtered);
        try std.testing.expectEqual(@as(usize, 0), filtered.len);
    }

    const global = try std.Io.net.IpAddress.parse("2606:4700::1111", 0);
    @memcpy(bytes[13..29], &global.ip6.bytes);
    const accepted = try addressesInScope(a, "addr", &bytes, 1795889000000, false);
    defer a.free(accepted);
    try std.testing.expectEqual(@as(usize, 1), accepted.len);
}

test "peer retry window survives brief sessions and resets after a stable minute" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var engine: Engine = undefined;
    var peer = Peer.init(try Endpoint.parse("8.8.8.8:8333", .mainnet), .mainnet, &engine);
    defer peer.deinit();
    const now = rt.mono();
    peer.retry_started_mono = now - retry_limit_ms - 100;
    peer.ready_since_mono = now - 100;
    peer.state = Label.init("ready");
    try std.testing.expect(!peer.retryExpired(now));
    peer.stateChange("failed", "EndOfStream");
    try std.testing.expect(peer.retryExpired(rt.mono()));
    peer.configured = true;
    try std.testing.expect(!peer.retryExpired(rt.mono()));
    peer.configured = false;
    peer.state = Label.init("ready");
    peer.ready_since_mono = rt.mono() - retry_limit_ms - 100;
    peer.stateChange("failed", "EndOfStream");
    try std.testing.expect(!peer.retryExpired(rt.mono()));
    peer.stateChange("connecting", "");
    peer.stateChange("connecting", "");
    try std.testing.expectEqual(@as(u64, 2), peer.attempts);
}
