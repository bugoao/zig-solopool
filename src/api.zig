const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Config = @import("config.zig").Config;
const Engine = @import("engine.zig").Engine;
const Metrics = @import("metrics.zig").Metrics;
const Stratum = @import("stratum.zig").Server;
const Submitter = @import("submit.zig").Submitter;
const peers_module = @import("peers.zig");
const Manager = peers_module.Manager;
const Origin = @import("http_origin.zig").Origin;
const Request = struct {
    method: []const u8,
    target: []const u8,
    path: []const u8,
    headers: []const u8,
    body: []const u8,
    fn header(r: Request, name: []const u8) []const u8 {
        var lines = std.mem.splitSequence(u8, r.headers, "\r\n");
        _ = lines.next();
        while (lines.next()) |line| {
            if (std.mem.indexOfScalar(u8, line, ':')) |colon| if (std.ascii.eqlIgnoreCase(line[0..colon], name)) return std.mem.trim(u8, line[colon + 1 ..], " \t");
        }
        return "";
    }
};
pub const Server = struct {
    config: *const Config,
    engine: *Engine,
    stats: *Metrics,
    stratum: *Stratum,
    submitter: *Submitter,
    peers: *Manager,
    listener: ?std.Io.net.Server = null,
    thread: ?std.Thread = null,
    listening: std.atomic.Value(bool) = .init(false),
    mutex: rt.Mutex = .{},
    connections: rt.List(rt.Stream),
    session: [64]u8 = undefined,
    csrf: [64]u8 = undefined,
    login_csrf: [64]u8 = undefined,
    session_started: i64 = 0,
    login_window: i64 = 0,
    login_attempts: u8 = 0,

    pub fn init(c: *const Config, e: *Engine, m: *Metrics, s: *Stratum, submit: *Submitter, peers: *Manager) !Server {
        var server: Server = .{ .config = c, .engine = e, .stats = m, .stratum = s, .submitter = submit, .peers = peers, .connections = rt.List(rt.Stream).init(rt.alloc), .session_started = rt.mono() };
        try secureToken(&server.session);
        try secureToken(&server.csrf);
        try secureToken(&server.login_csrf);
        return server;
    }
    pub fn start(s: *Server) !void {
        if (!s.config.api.enabled) return;
        const address = try std.Io.net.IpAddress.parse(s.config.api.listen_addr, s.config.api.listen_port);
        s.listener = try address.listen(rt.io, .{ .reuse_address = true });
        s.listening.store(true, .release);
        s.thread = try std.Thread.spawn(.{ .stack_size = 512 * 1024 }, acceptLoop, .{s});
        rt.log("HTTP API dashboard running", .{ .addr = s.listener.?.socket.address });
    }
    pub fn stop(s: *Server) void {
        if (!s.listening.swap(false, .acq_rel)) return;
        const host = if (std.mem.eql(u8, s.config.api.listen_addr, "0.0.0.0")) "127.0.0.1" else if (std.mem.eql(u8, s.config.api.listen_addr, "::")) "::1" else s.config.api.listen_addr;
        if (rt.connect(host, s.config.api.listen_port, 1000)) |stream| rt.close(stream) else |_| {}
        if (s.thread) |thread| thread.join();
        s.mutex.lock();
        for (s.connections.items) |stream| rt.shutdown(stream);
        s.mutex.unlock();
        while (true) {
            s.mutex.lock();
            const count = s.connections.items.len;
            s.mutex.unlock();
            if (count == 0) break;
            rt.sleep(10);
        }
        if (s.listener) |*listener| listener.deinit(rt.io);
    }
    pub fn deinit(s: *Server) void {
        s.connections.deinit();
    }
    fn acceptLoop(s: *Server) void {
        while (s.listening.load(.acquire) and !rt.stopping.load(.acquire)) {
            const stream = s.listener.?.accept(rt.io) catch {
                if (!s.listening.load(.acquire)) break;
                rt.sleep(100);
                continue;
            };
            if (!s.listening.load(.acquire) or rt.stopping.load(.acquire)) {
                rt.close(stream);
                break;
            }
            s.mutex.lock();
            if (s.connections.items.len >= 64) {
                s.mutex.unlock();
                rt.close(stream);
                continue;
            }
            s.connections.append(stream) catch {
                s.mutex.unlock();
                rt.close(stream);
                continue;
            };
            s.mutex.unlock();
            const thread = std.Thread.spawn(.{ .stack_size = 512 * 1024 }, serve, .{ s, stream }) catch {
                s.unregister(stream);
                rt.close(stream);
                continue;
            };
            thread.detach();
        }
    }
    fn unregister(s: *Server, stream: rt.Stream) void {
        s.mutex.lock();
        defer s.mutex.unlock();
        for (s.connections.items, 0..) |active, i| if (active.socket.handle == stream.socket.handle) {
            _ = s.connections.swapRemove(i);
            return;
        };
    }
    fn serve(s: *Server, stream: rt.Stream) void {
        defer s.unregister(stream);
        defer rt.close(stream);
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const request = readRequest(a, stream) catch {
            response(stream, 400, "application/json", "{\"error\":\"Invalid request\"}", "") catch {};
            return;
        };
        s.route(a, stream, request) catch |err| {
            const status: u16 = switch (@as(anyerror, err)) {
                error.AccessDenied, error.PermissionDenied, error.NoSpaceLeft, error.OutOfMemory, error.FileSystem => 500,
                error.PeerUnreachable => 502,
                error.ProbeInProgress, error.DiscoveryUnavailable => 409,
                error.ProbeCapacity => 429,
                else => 400,
            };
            jsonResponse(a, stream, status, .{ .@"error" = @errorName(err) }) catch {};
        };
    }
    fn ready(s: *Server, engine_ready: bool, queue: Submitter.Status) bool {
        return engine_ready and s.stratum.listening.load(.acquire) and queue.storage and queue.submission.available and s.peers.healthy.load(.acquire);
    }
    fn route(s: *Server, a: std.mem.Allocator, stream: rt.Stream, r: Request) !void {
        const get = std.mem.eql(u8, r.method, "GET");
        if (get and std.mem.eql(u8, r.path, "/api/stats")) {
            const m = s.stats.stats();
            const job = s.engine.snapshot();
            const queue = s.submitter.status();
            return jsonResponse(a, stream, 200, .{ .network = s.config.network, .ready = s.ready(job.ready, queue), .submission = queue.submission, .job = job, .networkHashRate = s.engine.networkHashRate(), .totals = m.totals, .bestShareUserAgent = m.best_share_agent.text(), .hashrate = m.hashrate, .connections = m.connections, .uptime = m.uptime, .validationAvgNs = m.validation_avg_ns, .zmqNotifications = s.engine.zmq_notifications.load(.monotonic) });
        }
        if (get and (std.mem.eql(u8, r.path, "/healthz") or std.mem.eql(u8, r.path, "/health/live"))) return jsonResponse(a, stream, 200, .{ .live = true });
        if (get and (std.mem.eql(u8, r.path, "/readyz") or std.mem.eql(u8, r.path, "/health/ready"))) {
            const job = s.engine.snapshot();
            const queue = s.submitter.status();
            const is_ready = s.ready(job.ready, queue);
            return jsonResponse(a, stream, if (is_ready) 200 else 503, .{ .ready = is_ready, .rpc = job.rpc, .storage = queue.storage, .submission = queue.submission });
        }
        if (get and (std.mem.eql(u8, r.path, "/") or std.mem.eql(u8, r.path, "/index.html"))) return response(stream, 200, "text/html; charset=utf-8", @embedFile("assets/dashboard.html"), "");
        if (get and std.mem.eql(u8, r.path, "/api/p2p/activity")) return jsonResponse(a, stream, 200, .{ .status = s.peers.publicStatus(), .events = try s.engine.activity.snapshot(a, .public, 8) });
        if (s.config.api.p2p_fast_peer_uuid != null) {
            if (std.mem.eql(u8, r.path, "/p2p-fast-peers")) {
                if (!get) return jsonResponse(a, stream, 405, .{ .@"error" = "Method not allowed" });
                return response(stream, 200, "text/html; charset=utf-8", try s.managementPage(a, r), "");
            }
            if (std.mem.eql(u8, r.path, "/api/p2p-fast/authenticate")) {
                if (!std.mem.eql(u8, r.method, "POST")) return jsonResponse(a, stream, 405, .{ .@"error" = "Method not allowed" });
                if (!s.allowsManagementOrigin(r, safeEqual(r.header("x-p2p-csrf-token"), &s.login_csrf))) return jsonResponse(a, stream, 403, .{ .@"error" = "Request origin does not match the management address", .code = "origin_mismatch" });
                if (!s.allowLoginAttempt()) return response(stream, 429, "application/json; charset=utf-8", try rt.json(a, .{ .@"error" = "Too many login attempts; retry after one minute", .code = "login_rate_limited" }), "Retry-After: 60\r\n");
                const value = try std.json.parseFromSliceLeaky(std.json.Value, a, r.body, .{ .allocate = .alloc_always });
                const supplied = field(value, "uuid");
                if (supplied != .string or !uuidEqual(supplied.string, s.config.api.p2p_fast_peer_uuid.?)) return jsonResponse(a, stream, 401, .{ .@"error" = "Invalid UUID" });
                var session: [64]u8 = undefined;
                var csrf: [64]u8 = undefined;
                try secureToken(&session);
                try secureToken(&csrf);
                s.mutex.lock();
                s.session = session;
                s.csrf = csrf;
                s.session_started = rt.mono();
                s.mutex.unlock();
                const secure = (try Origin.parse(r.header("origin"))).scheme == .https;
                const headers = try std.fmt.allocPrint(a, "Set-Cookie: p2p_session={s}; Path=/; Max-Age=43200; HttpOnly; SameSite=Strict{s}\r\n", .{ session, if (secure) "; Secure" else "" });
                return response(stream, 200, "application/json; charset=utf-8", try rt.json(a, .{ .authenticated = true, .csrfToken = csrf }), headers);
            }
            if (std.mem.startsWith(u8, r.path, "/api/p2p-fast/")) {
                if (!s.hasSession(r)) return jsonResponse(a, stream, 401, .{ .@"error" = "Authentication required" });
                if (!get and (!s.hasCsrf(r.header("x-p2p-csrf-token")) or !s.allowsManagementOrigin(r, true))) return jsonResponse(a, stream, 403, .{ .@"error" = "CSRF validation failed" });
                return s.manage(a, stream, r);
            }
        }
        if (!get) return jsonResponse(a, stream, 405, .{ .@"error" = "Method not allowed" });
        if (std.mem.eql(u8, r.path, "/api/config")) return jsonResponse(a, stream, 200, .{ .name = "Zig SoloPool", .network = s.config.network, .managementPath = if (s.config.api.p2p_fast_peer_uuid != null) @as(?[]const u8, "/p2p-fast-peers") else null });
        if (std.mem.eql(u8, r.path, "/api/workers")) return jsonResponse(a, stream, 200, try s.stats.workers(a, !std.mem.endsWith(u8, r.target, "all=1")));
        if (std.mem.eql(u8, r.path, "/api/shares")) return jsonResponse(a, stream, 200, try s.stats.shares(a));
        if (std.mem.eql(u8, r.path, "/api/blocks")) return jsonResponse(a, stream, 200, try s.stats.blocks(a));
        if (std.mem.eql(u8, r.path, "/api/info/chart")) return jsonResponse(a, stream, 200, try s.stats.chart(a));
        if (std.mem.eql(u8, r.path, "/api/info/best-share-chart")) return jsonResponse(a, stream, 200, try s.stats.bestShareChart(a));
        if (std.mem.eql(u8, r.path, "/api/pool")) {
            const m = s.stats.stats();
            return jsonResponse(a, stream, 200, .{ .totalHashRate = m.hashrate, .blockHeight = s.engine.snapshot().height -| 1, .totalMiners = m.connections, .blocksFound = try s.stats.blocks(a) });
        }
        if (std.mem.eql(u8, r.path, "/api/network")) {
            const j = s.engine.snapshot();
            return jsonResponse(a, stream, 200, .{ .chain = s.config.network, .blocks = j.height -| 1, .difficulty = j.networkDifficulty, .ready = j.ready });
        }
        if (std.mem.eql(u8, r.path, "/api/info")) return jsonResponse(a, stream, 200, .{ .blockData = try s.stats.blocks(a), .workers = try s.stats.workers(a, false), .uptime = s.stats.stats().uptime });
        if (std.mem.startsWith(u8, r.path, "/api/client/")) return s.clientInfo(a, stream, r.path[12..]);
        return jsonResponse(a, stream, 404, .{ .@"error" = "Not found" });
    }
    fn hasSession(s: *Server, r: Request) bool {
        var values = std.mem.splitScalar(u8, r.header("cookie"), ';');
        var count: usize = 0;
        var token: []const u8 = "";
        while (values.next()) |raw| {
            const value = std.mem.trim(u8, raw, " ");
            if (std.mem.startsWith(u8, value, "p2p_session=")) {
                count += 1;
                token = value[12..];
            }
        }
        s.mutex.lock();
        defer s.mutex.unlock();
        return rt.mono() - s.session_started <= 43200000 and count == 1 and safeEqual(token, &s.session);
    }
    fn hasCsrf(s: *Server, token: []const u8) bool {
        s.mutex.lock();
        defer s.mutex.unlock();
        return safeEqual(token, &s.csrf);
    }
    fn allowLoginAttempt(s: *Server) bool {
        s.mutex.lock();
        defer s.mutex.unlock();
        const now = rt.mono();
        if (now - s.login_window > 60000) {
            s.login_window = now;
            s.login_attempts = 0;
        }
        if (s.login_attempts >= 10) return false;
        s.login_attempts += 1;
        return true;
    }
    fn allowsManagementOrigin(s: *Server, r: Request, page_proven: bool) bool {
        if (std.mem.eql(u8, r.header("sec-fetch-site"), "cross-site")) return false;
        const origin = Origin.parse(r.header("origin")) catch return false;
        // An explicit origin remains strict. Otherwise the page's CSRF token
        // proves page access even if a proxy rewrites Host or drops its port.
        // Never infer a trusted origin from client-supplied forwarded headers.
        if (s.config.api.public_origin) |configured| return origin.eql(Origin.parse(configured) catch return false);
        return page_proven or origin.matchesAuthority(r.header("host"));
    }
    fn managementPage(s: *Server, a: std.mem.Allocator, r: Request) ![]u8 {
        const source = @embedFile("assets/peers.html");
        const authenticated = s.hasSession(r);
        var snapshot: [64]u8 = undefined;
        var token: []const u8 = "";
        if (authenticated) {
            s.mutex.lock();
            defer s.mutex.unlock();
            snapshot = s.csrf;
            token = &snapshot;
        }
        const page = try std.mem.replaceOwned(u8, a, source, "__P2P_FAST_CSRF_TOKEN__", token);
        defer a.free(page);
        return std.mem.replaceOwned(u8, a, page, "__P2P_FAST_LOGIN_CSRF_TOKEN__", &s.login_csrf);
    }
    fn manage(s: *Server, a: std.mem.Allocator, stream: rt.Stream, r: Request) !void {
        if (std.mem.eql(u8, r.method, "GET") and std.mem.eql(u8, r.path, "/api/p2p-fast/activity")) return jsonResponse(a, stream, 200, try s.engine.activity.snapshot(a, .management, 64));
        const get = std.mem.eql(u8, r.method, "GET");
        const post = std.mem.eql(u8, r.method, "POST");
        const del = std.mem.eql(u8, r.method, "DELETE");
        const value = if (r.body.len > 0) try std.json.parseFromSliceLeaky(std.json.Value, a, r.body, .{ .allocate = .alloc_always }) else std.json.Value.null;
        if (get and std.mem.eql(u8, r.path, "/api/p2p-fast/overview")) return jsonResponse(a, stream, 200, try s.peers.overview(a));
        if (get and std.mem.eql(u8, r.path, "/api/p2p-fast/peers")) return jsonResponse(a, stream, 200, try s.peers.snapshots(a));
        if (get and std.mem.eql(u8, r.path, "/api/p2p-fast/auto")) return jsonResponse(a, stream, 200, try s.peers.status(a));
        if (get and std.mem.eql(u8, r.path, "/api/p2p-fast/auto/candidates")) return jsonResponse(a, stream, 200, try s.peers.candidatePage(a, try pageQuery(a, r.target)));
        if (get and std.mem.eql(u8, r.path, "/api/p2p-fast/auto/blacklist")) return jsonResponse(a, stream, 200, try s.peers.blockedPage(a, try pageQuery(a, r.target)));
        if (post and std.mem.eql(u8, r.path, "/api/p2p-fast/auto/discovery")) return jsonResponse(a, stream, 202, try s.peers.requestDiscovery(a));
        if (get and std.mem.eql(u8, r.path, "/api/p2p-fast/peers/export")) return jsonResponse(a, stream, 200, try s.peers.exportPeers(a));
        if (std.mem.eql(u8, r.method, "PUT") and std.mem.eql(u8, r.path, "/api/p2p-fast/auto")) {
            if (value != .object) return error.InvalidPeerSettings;
            try s.peers.update(.{
                .enabled = optionalBoolean(field(value, "enabled")),
                .enableIpv6 = optionalBoolean(field(value, "enableIpv6")),
                .targetPeers = try smallInteger(field(value, "targetPeers")),
                .inactiveHours = try smallInteger(field(value, "inactiveHours")),
                .fixedInactiveHours = try smallInteger(field(value, "fixedInactiveHours")),
            });
            return jsonResponse(a, stream, 200, try s.peers.status(a));
        }
        if (del and std.mem.eql(u8, r.path, "/api/p2p-fast/auto/blacklist")) {
            const peer = try queryOptional(a, r.target, "peer");
            const removed = try s.peers.clearBlacklist(peer);
            if (peer != null) return jsonResponse(a, stream, 200, .{ .removed = removed });
            return jsonResponse(a, stream, 200, try s.peers.status(a));
        }
        if (post and std.mem.eql(u8, r.path, "/api/p2p-fast/peers/import")) {
            if (value != .array or value.array.items.len > 4096) return error.InvalidPeerImport;
            const peers = try a.alloc([]const u8, value.array.items.len);
            for (value.array.items, 0..) |p, i| {
                if (p != .string) return error.InvalidPeerImport;
                peers[i] = p.string;
            }
            const summary = std.mem.eql(u8, try query(a, r.target, "summary"), "1");
            const result = try s.peers.importCounted(peers);
            if (summary) return jsonResponse(a, stream, 200, result);
            return jsonResponse(a, stream, 200, try s.peers.snapshots(a));
        }
        const peer = if (field(value, "peer") == .string) rt.str(field(value, "peer")) else try query(a, r.target, "peer");
        if (peer.len == 0) return error.PeerRequired;
        if (post and std.mem.eql(u8, r.path, "/api/p2p-fast/peers/probe")) {
            const ping = try s.peers.probe(peer);
            return jsonResponse(a, stream, 200, .{ .peer = peer, .tcpPingMs = ping, .minimumMs = ping });
        }
        if (post and std.mem.eql(u8, r.path, "/api/p2p-fast/peers")) {
            try s.peers.add(peer);
            return jsonResponse(a, stream, 200, try s.peers.snapshots(a));
        }
        if (del and std.mem.eql(u8, r.path, "/api/p2p-fast/peers")) return jsonResponse(a, stream, 200, .{ .removed = try s.peers.remove(peer) });
        return jsonResponse(a, stream, 404, .{ .@"error" = "Not found" });
    }
    fn clientInfo(s: *Server, a: std.mem.Allocator, stream: rt.Stream, suffix: []const u8) !void {
        var parts = std.mem.splitScalar(u8, suffix, '/');
        const address = try decodeUri(a, parts.next() orelse "");
        if (!std.mem.eql(u8, address, s.config.coinbase.address)) return jsonResponse(a, stream, 404, .{ .@"error" = "Address not found" });
        const second = parts.next();
        if (second == null) {
            const all = try s.stats.workers(a, false);
            return jsonResponse(a, stream, 200, .{ .bestDifficulty = s.stats.stats().totals.best_difficulty, .workersCount = all.len, .workers = all });
        }
        if (std.mem.eql(u8, second.?, "chart")) return jsonResponse(a, stream, 200, try s.stats.chart(a));
        const worker_name = try decodeUri(a, second.?);
        const session_text = parts.next();
        const session = if (session_text) |text| std.fmt.parseInt(u64, text, 10) catch return error.InvalidSession else null;
        const filtered = try s.stats.clientWorkers(a, worker_name, session);
        if (filtered.len == 0) return jsonResponse(a, stream, 404, .{ .@"error" = "Worker not found" });
        return jsonResponse(a, stream, 200, .{ .workers = filtered, .chartData = try s.stats.workerChart(a, worker_name, session) });
    }
};
fn field(v: std.json.Value, key: []const u8) std.json.Value {
    if (v != .object) return .null;
    var it = v.object.iterator();
    while (it.next()) |e| if (std.ascii.eqlIgnoreCase(e.key_ptr.*, key)) return e.value_ptr.*;
    return .null;
}
fn optionalBoolean(v: std.json.Value) ?bool {
    return if (v == .bool) v.bool else null;
}
fn smallInteger(v: std.json.Value) !?u16 {
    if (v == .null) return null;
    const i = if (v == .integer) v.integer else if (v == .string) try std.fmt.parseInt(i64, v.string, 10) else return error.InvalidInteger;
    return std.math.cast(u16, i) orelse return error.InvalidInteger;
}
fn pageQuery(a: std.mem.Allocator, target: []const u8) !peers_module.Page {
    const offset = try query(a, target, "offset");
    const limit = try query(a, target, "limit");
    const search = try query(a, target, "q");
    var page: peers_module.Page = .{ .search = search };
    if (offset.len != 0) page.offset = try std.fmt.parseInt(usize, offset, 10);
    if (limit.len != 0) page.limit = try std.fmt.parseInt(usize, limit, 10);
    if (page.limit == 0 or page.limit > 100 or page.search.len > 256) return error.InvalidPeerPage;
    return page;
}
fn secureToken(out: *[64]u8) !void {
    var bytes: [32]u8 = undefined;
    try std.Io.randomSecure(rt.io, &bytes);
    const alphabet = "0123456789abcdef";
    for (bytes, 0..) |byte, i| {
        out[i * 2] = alphabet[byte >> 4];
        out[i * 2 + 1] = alphabet[byte & 15];
    }
}
fn uuidEqual(value: []const u8, expected: []const u8) bool {
    const text = std.mem.trim(u8, value, " \r\n\t");
    if (text.len != 36 or expected.len != 36) return false;
    var given: [36]u8 = undefined;
    var actual: [36]u8 = undefined;
    for (text, 0..) |char, i| {
        if (i == 8 or i == 13 or i == 18 or i == 23) {
            if (char != '-') return false;
        } else if (!std.ascii.isHex(char)) return false;
        given[i] = std.ascii.toLower(char);
        actual[i] = std.ascii.toLower(expected[i]);
    }
    return std.crypto.timing_safe.eql([36]u8, given, actual);
}
fn safeEqual(value: []const u8, expected: *const [64]u8) bool {
    if (value.len != 64) return false;
    return std.crypto.timing_safe.eql([64]u8, value[0..64].*, expected.*);
}
fn decodeUri(a: std.mem.Allocator, text: []const u8) ![]u8 {
    var out = rt.List(u8).init(a);
    errdefer out.deinit();
    var i: usize = 0;
    while (i < text.len) : (i += 1) {
        if (text[i] == '%') {
            if (i + 2 >= text.len) return error.InvalidUri;
            var byte: [1]u8 = undefined;
            try btc.unhex(&byte, text[i + 1 .. i + 3]);
            if (byte[0] == 0) return error.InvalidUri;
            try out.append(byte[0]);
            i += 2;
        } else try out.append(text[i]);
    }
    return out.toOwnedSlice();
}
fn query(a: std.mem.Allocator, target: []const u8, key: []const u8) ![]const u8 {
    return (try queryOptional(a, target, key)) orelse "";
}
fn queryOptional(a: std.mem.Allocator, target: []const u8, key: []const u8) !?[]const u8 {
    const start = std.mem.indexOfScalar(u8, target, '?') orelse return null;
    var items = std.mem.splitScalar(u8, target[start + 1 ..], '&');
    while (items.next()) |part| {
        const eq = std.mem.indexOfScalar(u8, part, '=') orelse part.len;
        if (std.mem.eql(u8, part[0..eq], key)) return if (eq == part.len) "" else try decodeUri(a, part[eq + 1 ..]);
    }
    return null;
}
fn readRequest(a: std.mem.Allocator, stream: rt.Stream) !Request {
    var buffer = rt.List(u8).init(a);
    var scratch: [8192]u8 = undefined;
    var end: ?usize = null;
    const deadline = rt.mono() + 10000;
    while (end == null) {
        const n = try rt.read(stream, &scratch, @max(1, deadline - rt.mono()));
        if (n == 0) return error.EndOfStream;
        try buffer.appendSlice(scratch[0..n]);
        end = std.mem.indexOf(u8, buffer.items, "\r\n\r\n");
        if ((end orelse buffer.items.len) > 8192) return error.HeadersTooLarge;
    }
    const headers = try a.dupe(u8, buffer.items[0..end.?]);
    var lines = std.mem.splitSequence(u8, headers, "\r\n");
    var first = std.mem.splitScalar(u8, lines.next() orelse return error.InvalidRequest, ' ');
    const method = first.next() orelse return error.InvalidRequest;
    const target = first.next() orelse return error.InvalidRequest;
    const version = first.next() orelse return error.InvalidRequest;
    if (!std.mem.startsWith(u8, target, "/") or !std.mem.eql(u8, version, "HTTP/1.1") or first.next() != null) return error.InvalidRequest;
    var length: usize = 0;
    var found_length = false;
    while (lines.next()) |line| {
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.InvalidHeader;
        if (std.ascii.eqlIgnoreCase(line[0..colon], "transfer-encoding")) return error.ChunkedRequestsUnsupported;
        if (std.ascii.eqlIgnoreCase(line[0..colon], "content-length")) {
            if (found_length) return error.DuplicateContentLength;
            found_length = true;
            length = try std.fmt.parseInt(usize, std.mem.trim(u8, line[colon + 1 ..], " \t"), 10);
        }
    }
    if (length > 65536) return error.BodyTooLarge;
    const body_start = end.? + 4;
    while (buffer.items.len - body_start < length) {
        const n = try rt.read(stream, &scratch, @max(1, deadline - rt.mono()));
        if (n == 0) return error.EndOfStream;
        try buffer.appendSlice(scratch[0..n]);
    }
    return .{ .method = method, .target = target, .path = target[0 .. std.mem.indexOfScalar(u8, target, '?') orelse target.len], .headers = headers, .body = buffer.items[body_start..][0..length] };
}
fn jsonResponse(a: std.mem.Allocator, stream: rt.Stream, status: u16, value: anytype) !void {
    try response(stream, status, "application/json; charset=utf-8", try rt.json(a, value), "");
}
fn response(stream: rt.Stream, status: u16, content_type: []const u8, body: []const u8, extra: []const u8) !void {
    const reason = switch (status) {
        200 => "OK",
        202 => "Accepted",
        302 => "Found",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        else => "Error",
    };
    const headers = try std.fmt.allocPrint(rt.alloc, "HTTP/1.1 {d} {s}\r\nContent-Type: {s}\r\nContent-Length: {d}\r\nConnection: close\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nX-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nContent-Security-Policy: default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'\r\n{s}\r\n", .{ status, reason, content_type, body.len, extra });
    defer rt.alloc.free(headers);
    try rt.write(stream, headers, 3000);
    try rt.write(stream, body, 3000);
}
