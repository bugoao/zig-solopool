const std = @import("std");
const rt = @import("runtime.zig");
const Config = @import("config.zig").Config;
pub const Rpc = struct {
    config: *const Config,
    client: std.http.Client,
    fresh_client: std.http.Client,
    chain_logged: std.atomic.Value(bool) = .init(false),
    pub fn init(config: *const Config) Rpc {
        return .{
            .config = config,
            .client = .{ .allocator = rt.alloc, .io = rt.io },
            .fresh_client = .{ .allocator = rt.alloc, .io = rt.io, .connection_pool = .{ .free_size = 0 } },
        };
    }
    pub fn deinit(r: *Rpc) void {
        r.client.deinit();
        r.fresh_client.deinit();
    }
    fn wait(ms: ?i64) void {
        const deadline = if (ms) |value| rt.mono() + value else std.math.maxInt(i64);
        while (!rt.stopping.load(.acquire) and rt.mono() < deadline) std.Io.sleep(rt.io, .fromMilliseconds(@min(50, deadline - rt.mono())), .awake) catch {
            return;
        };
    }
    fn fetch(r: *Rpc, method: []const u8, longpoll_request: bool, payload: []const u8, auth: []const u8, writer: *std.Io.Writer) anyerror!std.http.Client.FetchResult {
        const client = if (longpoll_request) &r.fresh_client else &r.client;
        return r.fetchOnce(client, !longpoll_request, payload, auth, writer) catch |err| {
            // An EOF before the response head leaves the writer empty. Retry
            // only these reads, inside the original request's timeout race.
            if (err != error.HttpConnectionClosing or longpoll_request or
                !(std.mem.eql(u8, method, "getblockchaininfo") or
                    std.mem.eql(u8, method, "getblockhash") or
                    std.mem.eql(u8, method, "getblocktemplate"))) return err;
            const result = try r.fetchOnce(&r.fresh_client, false, payload, auth, writer);
            rt.debugLog("RPC reconnected", .{ .method = method, .reason = @errorName(err) });
            return result;
        };
    }
    fn fetchOnce(r: *Rpc, client: *std.http.Client, keep_alive: bool, payload: []const u8, auth: []const u8, writer: *std.Io.Writer) anyerror!std.http.Client.FetchResult {
        const uri = try std.Uri.parse(r.config.bitcoind.rpc_url);
        var host_buffer: [std.Io.net.HostName.max_len]u8 = undefined;
        const host = try (uri.host orelse return error.UriMissingHost).toRaw(&host_buffer);
        const headers: std.http.Client.Request.Headers = .{ .content_type = .{ .override = "application/json" }, .authorization = .{ .override = auth } };
        if (!std.ascii.eqlIgnoreCase(uri.scheme, "http") or std.mem.indexOfScalar(u8, host, '_') == null) {
            return client.fetch(.{ .location = .{ .uri = uri }, .method = .POST, .payload = payload, .response_writer = writer, .redirect_behavior = .unhandled, .headers = headers, .keep_alive = keep_alive });
        }
        // std.http.Client.fetch applies RFC 1123 hostname validation before
        // connecting. Supply a connection validated for Docker DNS instead.
        // Keep the original URI for Host, wallet paths and query parameters.
        var request = request: {
            const connection = try client.connect(try rt.hostName(host), uri.port orelse 80, .plain);
            errdefer {
                connection.closing = true;
                client.connection_pool.release(connection, rt.io);
            }
            break :request try client.request(.POST, uri, .{ .connection = connection, .redirect_behavior = .unhandled, .headers = headers, .keep_alive = keep_alive });
        };
        defer request.deinit();
        request.transfer_encoding = .{ .content_length = payload.len };
        var body = try request.sendBodyUnflushed(&.{});
        try body.writer.writeAll(payload);
        try body.end();
        try request.connection.?.flush();
        var response = try request.receiveHead(&.{});
        const decompress_buffer: []u8 = switch (response.head.content_encoding) {
            .identity => &.{},
            .zstd => try rt.alloc.alloc(u8, std.compress.zstd.default_window_len),
            .deflate, .gzip => try rt.alloc.alloc(u8, std.compress.flate.max_window_len),
            .compress => return error.UnsupportedCompressionMethod,
        };
        defer rt.alloc.free(decompress_buffer);
        var transfer_buffer: [64]u8 = undefined;
        var decompress: std.http.Decompress = undefined;
        const reader = response.readerDecompressing(&transfer_buffer, &decompress, decompress_buffer);
        _ = reader.streamRemaining(writer) catch |err| switch (err) {
            error.ReadFailed => return response.bodyErr().?,
            else => |e| return e,
        };
        return .{ .status = response.head.status };
    }
    pub fn call(r: *Rpc, method: []const u8, params: anytype, ms: ?i64) !std.json.Parsed(std.json.Value) {
        const payload = try rt.json(rt.alloc, .{ .jsonrpc = "2.0", .id = @as(u32, 1), .method = method, .params = params });
        defer rt.alloc.free(payload);
        const credentials = if (r.config.bitcoind.rpc_cookie_file.len > 0) try rt.readFile(rt.alloc, r.config.bitcoind.rpc_cookie_file, 4096) else try std.fmt.allocPrint(rt.alloc, "{s}:{s}", .{ r.config.bitcoind.rpc_user, r.config.bitcoind.rpc_password });
        defer rt.alloc.free(credentials);
        const trimmed = std.mem.trim(u8, credentials, "\r\n ");
        const encoder = std.base64.standard.Encoder;
        const auth = try rt.alloc.alloc(u8, 6 + encoder.calcSize(trimmed.len));
        defer rt.alloc.free(auth);
        @memcpy(auth[0..6], "Basic ");
        _ = encoder.encode(auth[6..], trimmed);
        var output = std.Io.Writer.Allocating.init(rt.alloc);
        defer output.deinit();
        const Choice = union(enum) { response: anyerror!std.http.Client.FetchResult, expired: void };
        var buffer: [2]Choice = undefined;
        var select: std.Io.Select(Choice) = .init(rt.io, &buffer);
        defer select.cancelDiscard();
        try select.concurrent(.response, fetch, .{ r, method, ms == null, payload, auth, &output.writer });
        try select.concurrent(.expired, wait, .{ms});
        const response = switch (try select.await()) {
            .expired => return error.RpcTimeout,
            .response => |result| result catch |err| {
                rt.debugLog("RPC transport failed", .{ .method = method, .longpoll = ms == null, .reason = @errorName(err) });
                return err;
            },
        };
        if (output.written().len > 32 * 1024 * 1024) return error.RpcResponseTooLarge;
        if (response.status != .ok and output.written().len == 0) {
            rt.warn("RPC HTTP error", .{ .method = method, .status = @backingInt(response.status) });
            return error.RpcHttpError;
        }
        var parsed = rt.parse(rt.alloc, output.written()) catch |err| {
            // Core's overloaded work queue replies with plain text and 503.
            // Treat it as a temporary HTTP failure, preserving RPC grace.
            if (response.status != .ok) return error.RpcHttpError;
            return err;
        };
        errdefer parsed.deinit();
        const rpc_error = rt.get(parsed.value, "error");
        if (rpc_error != .null) {
            rt.warn("RPC rejected", .{ .method = method, .code = rt.int(rt.get(rpc_error, "code"), 0), .message = rt.str(rt.get(rpc_error, "message")) });
            return error.RpcRejected;
        }
        if (response.status != .ok) return error.RpcHttpError;
        return parsed;
    }
    pub fn regular(r: *Rpc, method: []const u8, params: anytype) !std.json.Parsed(std.json.Value) {
        return r.call(method, params, r.config.bitcoind.rpc_timeout_ms);
    }
    pub fn longpoll(r: *Rpc, params: anytype) !std.json.Parsed(std.json.Value) {
        // Idle longpoll is healthy. Cancel only for shutdown or transport error,
        // so abandoned requests cannot accumulate in Core's RPC work queue.
        return r.call("getblocktemplate", params, null);
    }
    pub fn guard(r: *Rpc) !void {
        var response = try r.regular("getblockchaininfo", .{});
        defer response.deinit();
        const result = rt.get(response.value, "result");
        const expected = switch (try r.config.chain()) {
            .mainnet => "main",
            .testnet => "test",
            .regtest => "regtest",
        };
        if (!std.mem.eql(u8, rt.str(rt.get(result, "chain")), expected)) return error.ChainMismatch;
        if (rt.boolean(rt.get(result, "initialblockdownload"), true)) return error.InitialBlockDownload;
        var genesis = try r.regular("getblockhash", .{@as(u32, 0)});
        defer genesis.deinit();
        const known = switch (try r.config.chain()) {
            .mainnet => "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f",
            .testnet => "000000000933ea01ad0ee984209779baaec3ced90fa3f408719526f8d77f4943",
            .regtest => "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206",
        };
        if (!std.mem.eql(u8, rt.str(rt.get(genesis.value, "result")), known)) return error.GenesisMismatch;
        if (!r.chain_logged.swap(true, .monotonic)) rt.log("bitcoind chain verified", .{
            .config_network = r.config.network,
            .chain = rt.str(rt.get(result, "chain")),
            .blocks = rt.int(rt.get(result, "blocks"), 0),
            .headers = rt.int(rt.get(result, "headers"), 0),
            .ibd = rt.boolean(rt.get(result, "initialblockdownload"), true),
        });
    }
};
