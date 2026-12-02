const std = @import("std");
const rt = @import("runtime.zig");
const Config = @import("config.zig").Config;
const max_rpc_response_bytes = 32 * 1024 * 1024;
const rpc_response_buffer_bytes = 4096;

const BoundedResponseWriter = struct {
    allocating: *std.Io.Writer.Allocating,
    limit: usize,
    too_large: bool = false,
    buffer: [rpc_response_buffer_bytes]u8,
    writer: std.Io.Writer,

    fn init(bounded: *BoundedResponseWriter, allocating: *std.Io.Writer.Allocating, limit: usize) void {
        bounded.* = .{
            .allocating = allocating,
            .limit = limit,
            .buffer = undefined,
            .writer = .{ .vtable = &vtable, .buffer = &.{} },
        };
        // Bind only after the object reaches its final address.
        bounded.writer.buffer = &bounded.buffer;
    }

    const vtable: std.Io.Writer.VTable = .{
        .drain = drain,
        .rebase = rebase,
    };

    fn drain(writer: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const bounded: *BoundedResponseWriter = @fieldParentPtr("writer", writer);
        const count = std.Io.Writer.countSplat(data, splat);
        const written = bounded.allocating.writer.end;
        const remaining = bounded.limit -| written;
        const buffered = writer.buffered();
        const accepted_buffered = @min(buffered.len, remaining);
        const accepted = @min(count, remaining - accepted_buffered);
        const required = written + accepted_buffered + accepted;
        if (required > bounded.allocating.writer.buffer.len) {
            const current = bounded.allocating.writer.buffer.len;
            const doubled = if (current == 0) @as(usize, 4096) else current * 2;
            const capacity = @min(bounded.limit, @max(required, doubled));
            bounded.allocating.ensureTotalCapacityPrecise(capacity) catch return error.WriteFailed;
        }

        bounded.allocating.writer.writeAll(buffered[0..accepted_buffered]) catch return error.WriteFailed;
        writer.end = 0;
        const written_now = bounded.allocating.writer.writeSplatHeaderLimit(&.{}, data, splat, .limited(accepted)) catch return error.WriteFailed;
        if (accepted_buffered != buffered.len or accepted != count) {
            bounded.too_large = true;
            return error.WriteFailed;
        }
        return written_now;
    }

    fn rebase(writer: *std.Io.Writer, preserve: usize, capacity: usize) std.Io.Writer.Error!void {
        if (preserve > writer.buffer.len or capacity > writer.buffer.len - preserve) return error.WriteFailed;
        return std.Io.Writer.defaultRebase(writer, preserve, capacity);
    }
};

fn streamResponse(reader: *std.Io.Reader, writer: *BoundedResponseWriter) anyerror!void {
    _ = reader.streamRemaining(&writer.writer) catch |err| switch (err) {
        error.ReadFailed => return error.ReadFailed,
        error.WriteFailed => if (writer.too_large) return error.RpcResponseTooLarge else return error.WriteFailed,
    };
    try flushResponse(writer);
}

fn flushResponse(writer: *BoundedResponseWriter) !void {
    writer.writer.flush() catch {
        if (writer.too_large) return error.RpcResponseTooLarge;
        return error.WriteFailed;
    };
}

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
    fn fetch(r: *Rpc, method: []const u8, longpoll_request: bool, payload: []const u8, auth: []const u8, writer: *BoundedResponseWriter) anyerror!std.http.Client.FetchResult {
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
    fn fetchOnce(r: *Rpc, client: *std.http.Client, keep_alive: bool, payload: []const u8, auth: []const u8, writer: *BoundedResponseWriter) anyerror!std.http.Client.FetchResult {
        const uri = try std.Uri.parse(r.config.bitcoind.rpc_url);
        var host_buffer: [std.Io.net.HostName.max_len]u8 = undefined;
        const host = try (uri.host orelse return error.UriMissingHost).toRaw(&host_buffer);
        const headers: std.http.Client.Request.Headers = .{ .content_type = .{ .override = "application/json" }, .authorization = .{ .override = auth } };
        if (!std.ascii.eqlIgnoreCase(uri.scheme, "http") or std.mem.indexOfScalar(u8, host, '_') == null) {
            const result = client.fetch(.{ .location = .{ .uri = uri }, .method = .POST, .payload = payload, .response_writer = &writer.writer, .redirect_behavior = .unhandled, .headers = headers, .keep_alive = keep_alive }) catch |err| {
                if (err == error.WriteFailed and writer.too_large) return error.RpcResponseTooLarge;
                return err;
            };
            try flushResponse(writer);
            return result;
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
        streamResponse(reader, writer) catch |err| switch (err) {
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
        var bounded_output: BoundedResponseWriter = undefined;
        BoundedResponseWriter.init(&bounded_output, &output, max_rpc_response_bytes);
        const Choice = union(enum) { response: anyerror!std.http.Client.FetchResult, expired: void };
        var buffer: [2]Choice = undefined;
        var select: std.Io.Select(Choice) = .init(rt.io, &buffer);
        defer select.cancelDiscard();
        try select.concurrent(.response, fetch, .{ r, method, ms == null, payload, auth, &bounded_output });
        try select.concurrent(.expired, wait, .{ms});
        const response = switch (try select.await()) {
            .expired => return error.RpcTimeout,
            .response => |result| result catch |err| {
                rt.debugLog("RPC transport failed", .{ .method = method, .longpoll = ms == null, .reason = @errorName(err) });
                return err;
            },
        };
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

test "RPC response writer drains buffered bytes before providing a destination" {
    var output = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer output.deinit();
    var bounded: BoundedResponseWriter = undefined;
    BoundedResponseWriter.init(&bounded, &output, rpc_response_buffer_bytes * 2);
    var staged: [rpc_response_buffer_bytes]u8 = undefined;
    @memset(&staged, 'x');
    try bounded.writer.writeAll(&staged);
    try std.testing.expectEqual(rpc_response_buffer_bytes, bounded.writer.end);

    const writable = try bounded.writer.writableSliceGreedy(1);

    try std.testing.expectEqual(rpc_response_buffer_bytes, writable.len);
    try std.testing.expectEqual(@as(usize, 0), bounded.writer.end);
    try std.testing.expectEqualSlices(u8, &staged, output.written());
}

test "RPC response stream accepts exactly the configured limit" {
    var output = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer output.deinit();
    var bounded: BoundedResponseWriter = undefined;
    BoundedResponseWriter.init(&bounded, &output, 8);
    var reader = std.Io.Reader.fixed("12345678");

    try streamResponse(&reader, &bounded);

    try std.testing.expectEqualStrings("12345678", output.written());
    try std.testing.expect(!bounded.too_large);
    try std.testing.expect(output.writer.buffer.len <= 8);
}

test "RPC response stream rejects the first byte beyond the configured limit" {
    var output = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer output.deinit();
    var bounded: BoundedResponseWriter = undefined;
    BoundedResponseWriter.init(&bounded, &output, 8);
    var reader = std.Io.Reader.fixed("123456789");

    try std.testing.expectError(error.RpcResponseTooLarge, streamResponse(&reader, &bounded));

    try std.testing.expectEqualStrings("12345678", output.written());
    try std.testing.expect(bounded.too_large);
    try std.testing.expect(output.writer.buffer.len <= 8);
}

test "RPC response stream flushes content larger than its staging buffer" {
    var output = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer output.deinit();
    var bounded: BoundedResponseWriter = undefined;
    BoundedResponseWriter.init(&bounded, &output, rpc_response_buffer_bytes * 2);
    var response: [rpc_response_buffer_bytes + 1]u8 = undefined;
    @memset(&response, 'r');
    var reader = std.Io.Reader.fixed(&response);

    try streamResponse(&reader, &bounded);

    try std.testing.expectEqualSlices(u8, &response, output.written());
    try std.testing.expectEqual(@as(usize, 0), bounded.writer.end);
    try std.testing.expect(output.writer.buffer.len <= rpc_response_buffer_bytes * 2);
}
