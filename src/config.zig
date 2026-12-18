const std = @import("std");
const addr = @import("address.zig");
pub const Config = struct {
    network: []const u8 = "mainnet",
    log_level: []const u8 = "info",
    stratum: struct {
        listen_addr: []const u8 = "127.0.0.1",
        listen_port: u16 = 3333,
        extranonce1_size: u8 = 4,
        extranonce2_size: u8 = 8,
        // Accepted only for compatibility with old configs; the value is ignored.
        max_connections: ?u64 = null,
        connection_limit: u32 = 1024,
        max_message_bytes: u32 = 65536,
        send_queue_capacity: u32 = 64,
        write_timeout_secs: u32 = 5,
        clean_broadcast_timeout_ms: u32 = 1500,
        late_share_grace_ms: u32 = 2000,
        idle_timeout_secs: u32 = 60,
        public_url: []const u8 = "",
    } = .{},
    bitcoind: struct {
        rpc_url: []const u8 = "http://127.0.0.1:8332",
        rpc_user: []const u8 = "",
        rpc_password: []const u8 = "",
        rpc_cookie_file: []const u8 = "",
        rpc_timeout_ms: u32 = 10000,
        failure_grace_ms: u32 = 30000,
        zmq_block_urls: []const []const u8 = &.{},
        p2p_fast_peer: ?[]const u8 = null,
    } = .{},
    coinbase: struct { address: []const u8 = "", message: []const u8 = "ZigSolo", segwit_commitment: bool = true } = .{},
    difficulty: Difficulty = .{},
    runtime: struct { data_dir: []const u8 = "data", keep_old_jobs: u8 = 3, max_retired_jobs: u8 = 8, retired_job_max_age_secs: u32 = 15, max_retained_transaction_bytes: u64 = 67108864, max_share_keys: u32 = 16384, max_pending_blocks: u32 = 256, stats_interval_secs: u32 = 30 } = .{},
    api: struct { enabled: bool = true, listen_addr: []const u8 = "127.0.0.1", listen_port: u16 = 7152, public_origin: ?[]const u8 = null, p2p_fast_peer_uuid: ?[]const u8 = null } = .{},
    p2p: struct { enabled: bool = true, auto_enabled: bool = true, target_peers: u16 = 30, inactive_hours: u16 = 24, fixed_inactive_hours: u16 = 24, enable_ipv6: bool = false, discovery_seeds: []const []const u8 = &.{}, allow_regtest_fast: bool = true, regtest_discovery: bool = false } = .{},
    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Config) {
        return std.json.parseFromSlice(Config, a, bytes, .{ .allocate = .alloc_always }) catch |err| {
            if (err != error.UnknownField) return err;
            // Accept the removed fast-job timeout in existing config files.
            var old = try std.json.parseFromSlice(std.json.Value, a, bytes, .{ .allocate = .alloc_always, .parse_numbers = false });
            errdefer old.deinit();
            if (old.value != .object) return err;
            const node = old.value.object.getPtr("bitcoind") orelse return err;
            if (node.* != .object or !node.object.orderedRemove("p2p_fast_job_timeout_ms")) return err;
            const config = try std.json.parseFromValueLeaky(Config, old.arena.allocator(), old.value, .{});
            return .{ .arena = old.arena, .value = config };
        };
    }
    pub fn chain(c: *const Config) !addr.Network {
        if (std.mem.eql(u8, c.network, "mainnet") or std.mem.eql(u8, c.network, "bitcoin")) return .mainnet;
        if (std.mem.eql(u8, c.network, "testnet")) return .testnet;
        if (std.mem.eql(u8, c.network, "regtest")) return .regtest;
        return error.UnsupportedNetwork;
    }
    pub fn validate(c: *const Config) !void {
        const n = try c.chain();
        if (n == .mainnet and !c.coinbase.segwit_commitment) return error.MainnetRequiresSegwitCommitment;
        if (c.bitcoind.rpc_url.len == 0 or (c.bitcoind.rpc_cookie_file.len == 0 and (c.bitcoind.rpc_user.len == 0 or c.bitcoind.rpc_password.len == 0))) return error.RpcCredentialsRequired;
        if (c.stratum.extranonce1_size < 1 or c.stratum.extranonce1_size > 8 or c.stratum.extranonce2_size < 1 or c.stratum.extranonce2_size > 8) return error.InvalidExtranonceSize;
        if (c.stratum.connection_limit < 1 or c.stratum.connection_limit > 4096 or c.stratum.max_message_bytes < 1024 or c.stratum.max_message_bytes > 1048576 or c.stratum.send_queue_capacity < 4 or c.stratum.send_queue_capacity > 4096 or c.stratum.write_timeout_secs < 1 or c.stratum.write_timeout_secs > 300) return error.InvalidStratumLimits;
        if (c.stratum.clean_broadcast_timeout_ms < 100 or c.stratum.clean_broadcast_timeout_ms > 30000 or c.stratum.late_share_grace_ms > 30000 or c.stratum.listen_port == 0 or (c.api.enabled and c.api.listen_port == 0)) return error.InvalidStratumLimits;
        _ = try addr.decode(c.coinbase.address, n);
        if (c.coinbase.message.len > 80 or c.runtime.keep_old_jobs > 64 or c.runtime.max_retired_jobs < 1 or c.runtime.max_retired_jobs > 64 or c.runtime.max_share_keys < 64 or c.runtime.max_share_keys > 1048576 or c.runtime.max_pending_blocks < 1 or c.runtime.max_pending_blocks > 4096) return error.InvalidRuntimeLimits;
        if (c.bitcoind.rpc_timeout_ms < 100 or c.bitcoind.rpc_timeout_ms > 120000 or c.bitcoind.failure_grace_ms > 120000) return error.InvalidRpcLimits;
        if (c.runtime.retired_job_max_age_secs < 1 or c.runtime.retired_job_max_age_secs > 300 or c.runtime.stats_interval_secs < 1 or c.runtime.max_retained_transaction_bytes > 17179869184) return error.InvalidRuntimeLimits;
        try c.difficulty.validate();
        if (c.api.public_origin) |origin| _ = @import("http_origin.zig").Origin.parse(origin) catch return error.InvalidPublicOrigin;
        if (c.api.p2p_fast_peer_uuid) |uuid| {
            if (uuid.len != 36) return error.InvalidManagementUuid;
            for (uuid, 0..) |ch, i| {
                if (i == 8 or i == 13 or i == 18 or i == 23) {
                    if (ch != '-') return error.InvalidManagementUuid;
                } else if (!std.ascii.isHex(ch)) return error.InvalidManagementUuid;
            }
        }
        if (c.p2p.target_peers < 1 or c.p2p.target_peers > 128 or c.p2p.inactive_hours < 1 or c.p2p.inactive_hours > 168 or c.p2p.fixed_inactive_hours < 1 or c.p2p.fixed_inactive_hours > 168) return error.InvalidPeerLimits;
        if (c.p2p.regtest_discovery and (n != .regtest or c.p2p.discovery_seeds.len == 0)) return error.InvalidRegtestDiscovery;
        if (c.p2p.regtest_discovery) for (c.p2p.discovery_seeds) |seed| {
            const endpoint = try @import("p2p.zig").Endpoint.parse(seed, n);
            defer endpoint.deinit();
            const ip = std.Io.net.IpAddress.parse(endpoint.host, endpoint.port) catch return error.InvalidRegtestDiscovery;
            if (!@import("p2p.zig").loopbackIp(ip)) return error.InvalidRegtestDiscovery;
        };
    }
};
pub const Difficulty = struct {
    min: f64 = 0.00001,
    max: f64 = 1e12,
    default: f64 = 8192,
    target_time_secs: f64 = 5,
    retarget_time_secs: f64 = 30,
    retarget_share_burst: u32 = 8,
    variance_percent: f64 = 30,
    retarget_smoothing: f64 = 0.25,
    max_step_up: f64 = 2,
    max_step_up_burst: f64 = 32,
    max_step_down: f64 = 0.5,
    pub fn validate(d: Difficulty) !void {
        const values = [_]f64{ d.min, d.max, d.default, d.target_time_secs, d.retarget_time_secs, d.variance_percent, d.retarget_smoothing, d.max_step_up, d.max_step_up_burst, d.max_step_down };
        for (values) |v| if (!std.math.isFinite(v)) return error.InvalidDifficulty;
        if (d.min <= 0 or d.max < d.min or d.max > 1e18 or d.default < d.min or d.default > d.max or d.target_time_secs < 0.1 or d.retarget_time_secs < 0.1 or d.retarget_share_burst < 2 or d.variance_percent < 0 or d.variance_percent > 90 or d.retarget_smoothing < 0.05 or d.retarget_smoothing > 1 or d.max_step_up < 1.1 or d.max_step_up_burst < d.max_step_up or d.max_step_down <= 0 or d.max_step_down >= 1) return error.InvalidDifficulty;
    }
};

test "only mainnet requires SegWit coinbase commitment in the configuration" {
    var c: Config = .{
        .bitcoind = .{ .rpc_user = "test", .rpc_password = "test" },
        .coinbase = .{ .address = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa" },
    };
    try c.validate();
    for ([_][]const u8{ "mainnet", "bitcoin" }) |name| {
        c.network = name;
        c.coinbase.segwit_commitment = false;
        try std.testing.expectError(error.MainnetRequiresSegwitCommitment, c.validate());
        c.coinbase.segwit_commitment = true;
        try c.validate();
    }
    c.coinbase.address = "mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn";
    c.coinbase.segwit_commitment = false;
    for ([_][]const u8{ "testnet", "regtest" }) |name| {
        c.network = name;
        try c.validate();
    }
}

test "legacy connection counts do not restrict config or extranonce size" {
    var c: Config = .{
        .network = "regtest",
        .bitcoind = .{ .rpc_user = "test", .rpc_password = "test" },
        .coinbase = .{ .address = "mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn" },
        .stratum = .{ .extranonce1_size = 1 },
    };
    try c.validate();
    for ([_]u64{ 0, 1, 256, 4096, 4097, std.math.maxInt(u64) }) |legacy_limit| {
        c.stratum.max_connections = legacy_limit;
        try c.validate();
    }
}

test "Stratum connection limit has a finite validated range" {
    var c: Config = .{
        .network = "regtest",
        .bitcoind = .{ .rpc_user = "test", .rpc_password = "test" },
        .coinbase = .{ .address = "mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn" },
    };
    try c.validate();
    c.stratum.connection_limit = 0;
    try std.testing.expectError(error.InvalidStratumLimits, c.validate());
    c.stratum.connection_limit = 4096;
    try c.validate();
    c.stratum.connection_limit = 4097;
    try std.testing.expectError(error.InvalidStratumLimits, c.validate());
}
