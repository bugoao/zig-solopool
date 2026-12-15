const std = @import("std");
const rt = @import("runtime.zig");
const Config = @import("config.zig").Config;
const Rpc = @import("rpc.zig").Rpc;
const Endpoint = @import("p2p.zig").Endpoint;

// Exercise real sockets without depending on Docker DNS or changing /etc/hosts.
const Dns = struct {
    const host = "bitcoin_bitcoind_1";

    fn lookup(_: ?*anyopaque, name: std.Io.net.HostName, results: *std.Io.Queue(std.Io.net.HostName.LookupResult), options: std.Io.net.HostName.LookupOptions) std.Io.net.HostName.LookupError!void {
        defer results.close(rt.io);
        if (!std.mem.eql(u8, name.bytes, host) and !std.mem.eql(u8, name.bytes, "127.0.0.1")) return error.UnknownHostName;
        results.putOne(rt.io, .{ .address = std.Io.net.IpAddress.parse("127.0.0.1", options.port) catch unreachable }) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.Closed => unreachable,
        };
    }

    fn vtable() std.Io.VTable {
        var table = std.testing.io.vtable.*;
        table.netLookup = lookup;
        return table;
    }
};

test "Docker hostname validation retains DNS label and total length limits" {
    const label: [63]u8 = @splat('_');
    const last_label: [61]u8 = @splat('_');
    const longest = label ++ "." ++ label ++ "." ++ label ++ "." ++ last_label;
    try std.testing.expectEqualStrings(longest, (try rt.hostName(longest)).bytes);
    try std.testing.expectEqualStrings(longest ++ ".", (try rt.hostName(longest ++ ".")).bytes);
    try std.testing.expectError(error.NameTooLong, rt.hostName(longest ++ "_"));
    try std.testing.expectError(error.NameTooLong, rt.hostName(longest ++ "__"));
    try std.testing.expectError(error.InvalidHostName, rt.hostName(label ++ "_"));
    for ([_][]const u8{ "", ".", "a..b", "bad_name\x00", "bad_name\r\n", "bad_name/path" }) |host| {
        try std.testing.expectError(error.InvalidHostName, rt.hostName(host));
    }
    for ([_][]const u8{ "localhost", "host.docker.internal", "Bitcoin_Bitcoind_1", "bitcoin_bitcoind_1." }) |host| {
        try std.testing.expectEqualStrings(host, (try rt.hostName(host)).bytes);
    }
}

test "P2P and ZMQ endpoints accept Docker container names and reject malformed names" {
    rt.alloc = std.testing.allocator;
    for ([_][]const u8{ "bitcoin_bitcoind_1", "libre-relay_bitcoind_1", "bitcoin-knots_bitcoind_1" }) |host| {
        const endpoint = try Endpoint.parse(host, .mainnet);
        defer endpoint.deinit();
        try std.testing.expectEqualStrings(host, endpoint.host);
        try std.testing.expectEqual(@as(u16, 8333), endpoint.port);
    }
    const endpoint = try Endpoint.parse("BITCOIN_BITCOIND_1:28332", .mainnet);
    defer endpoint.deinit();
    try std.testing.expectEqualStrings("bitcoin_bitcoind_1:28332", endpoint.text);
    for ([_][]const u8{ "bad..name", "-bad_name", "bad_name-", "bad_name!", "bad_name?", "bad_name#" }) |host| {
        try std.testing.expectError(error.InvalidHostName, Endpoint.parse(host, .mainnet));
    }
}

test "P2P and ZMQ sockets resolve the original Docker container name" {
    var table = Dns.vtable();
    rt.io = .{ .userdata = std.testing.io.userdata, .vtable = &table };
    defer rt.io = std.testing.io;
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(rt.io, .{ .reuse_address = true });
    defer listener.deinit(rt.io);
    const stream = try rt.connect(Dns.host, listener.socket.address.getPort(), 1000);
    defer rt.close(stream);
    const accepted = try listener.accept(rt.io);
    defer rt.close(accepted);
}

fn respond(listener: *std.Io.net.Server) !void {
    const stream = try listener.accept(rt.io);
    defer rt.close(stream);
    var input_buffer: [4096]u8 = undefined;
    var output_buffer: [4096]u8 = undefined;
    var input = stream.reader(rt.io, &input_buffer);
    var output = stream.writer(rt.io, &output_buffer);
    var server = std.http.Server.init(&input.interface, &output.interface);
    var request = try server.receiveHead();
    try std.testing.expectEqual(std.http.Method.POST, request.head.method);
    try std.testing.expectEqualStrings("/wallet/pool?test=1", request.head.target);
    try std.testing.expect(std.mem.indexOf(u8, request.head_buffer, "host: bitcoin_bitcoind_1:") != null);
    try std.testing.expect(std.mem.indexOf(u8, request.head_buffer, "authorization: Basic dGVzdDpzZWNyZXQ=") != null);
    try request.respond("{\"result\":{\"chain\":\"regtest\"},\"error\":null,\"id\":1}", .{ .keep_alive = false });
}

test "RPC connects to Docker names while preserving the Host header path and credentials" {
    var table = Dns.vtable();
    rt.io = .{ .userdata = std.testing.io.userdata, .vtable = &table };
    defer rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    rt.stopping.store(false, .release);
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(rt.io, .{ .reuse_address = true });
    defer listener.deinit(rt.io);
    var response = try rt.io.concurrent(respond, .{&listener});
    defer response.cancel(rt.io) catch {};
    const url = try std.fmt.allocPrint(rt.alloc, "http://{s}:{d}/wallet/pool?test=1", .{ Dns.host, listener.socket.address.getPort() });
    defer rt.alloc.free(url);
    var c: Config = .{};
    c.bitcoind.rpc_url = url;
    c.bitcoind.rpc_user = "test";
    c.bitcoind.rpc_password = "secret";
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var result = try rpc.regular("getblockchaininfo", .{});
    defer result.deinit();
    try std.testing.expectEqualStrings("regtest", rt.str(rt.get(rt.get(result.value, "result"), "chain")));
    try response.await(rt.io);
}

fn closeBeforeSecondResponse(listener: *std.Io.net.Server) !void {
    const reply = "{\"result\":true,\"error\":null,\"id\":1}";
    var input_buffer: [4096]u8 = undefined;
    var output_buffer: [4096]u8 = undefined;
    {
        const stream = try listener.accept(rt.io);
        defer rt.close(stream);
        var input = stream.reader(rt.io, &input_buffer);
        var output = stream.writer(rt.io, &output_buffer);
        var server = std.http.Server.init(&input.interface, &output.interface);
        var first = try server.receiveHead();
        try std.testing.expect(first.head.keep_alive);
        try first.respond(reply, .{});

        var reused = try server.receiveHead();
        try std.testing.expect(reused.head.keep_alive);
        try std.testing.expectEqualStrings("/wallet/pool?test=1", reused.head.target);
        const body = try reused.readerExpectContinue(&.{});
        _ = try body.discardRemaining();
        // Close with the request fully read and no response head sent.
    }
    const stream = try listener.accept(rt.io);
    defer rt.close(stream);
    var input = stream.reader(rt.io, &input_buffer);
    var output = stream.writer(rt.io, &output_buffer);
    var server = std.http.Server.init(&input.interface, &output.interface);
    var retry = try server.receiveHead();
    try std.testing.expect(!retry.head.keep_alive);
    try std.testing.expectEqualStrings("/wallet/pool?test=1", retry.head.target);
    try retry.respond(reply, .{ .keep_alive = false });
}

test "RPC retries an EOF before the response head on a fresh connection" {
    var table = Dns.vtable();
    rt.io = .{ .userdata = std.testing.io.userdata, .vtable = &table };
    defer rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    rt.stopping.store(false, .release);
    for ([_][]const u8{ "127.0.0.1", Dns.host }) |host| {
        const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
        var listener = try address.listen(rt.io, .{ .reuse_address = true });
        defer listener.deinit(rt.io);
        var response = try rt.io.concurrent(closeBeforeSecondResponse, .{&listener});
        defer response.cancel(rt.io) catch {};
        const url = try std.fmt.allocPrint(rt.alloc, "http://{s}:{d}/wallet/pool?test=1", .{ host, listener.socket.address.getPort() });
        defer rt.alloc.free(url);
        var c: Config = .{};
        c.bitcoind.rpc_url = url;
        c.bitcoind.rpc_user = "test";
        c.bitcoind.rpc_password = "secret";
        c.bitcoind.rpc_timeout_ms = 1500;
        var rpc = Rpc.init(&c);
        defer rpc.deinit();
        for (0..2) |index| {
            var result = rpc.regular("getblockchaininfo", .{}) catch |err| {
                std.debug.print("RPC call {d} to {s} failed: {s}\n", .{ index + 1, host, @errorName(err) });
                return err;
            };
            defer result.deinit();
            try std.testing.expect(rt.boolean(rt.get(result.value, "result"), false));
        }
        try response.await(rt.io);
        try std.testing.expectEqual(@as(usize, 0), rpc.fresh_client.connection_pool.free_len);
    }
}
