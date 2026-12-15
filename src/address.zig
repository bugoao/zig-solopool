const std = @import("std");
const btc = @import("bitcoin.zig");
pub const Network = enum { mainnet, testnet, regtest };
pub const Script = struct {
    data: [42]u8 = @splat(0),
    len: u8 = 0,
    pub fn bytes(s: *const Script) []const u8 {
        return s.data[0..s.len];
    }
};
pub fn decode(text: []const u8, network: Network) !Script {
    if (text.len < 14 or text.len > 90) return error.InvalidAddress;
    if (std.ascii.startsWithIgnoreCase(text, "bc1") or std.ascii.startsWithIgnoreCase(text, "tb1") or std.ascii.startsWithIgnoreCase(text, "bcrt1")) return witness(text, network);
    const alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    var value: u256 = 0;
    for (text) |ch| {
        const digit = std.mem.indexOfScalar(u8, alphabet, ch) orelse return error.InvalidAddress;
        const mul = @mulWithOverflow(value, 58);
        if (mul[1] != 0) return error.InvalidAddress;
        const add = @addWithOverflow(mul[0], @as(u256, digit));
        if (add[1] != 0) return error.InvalidAddress;
        value = add[0];
    }
    var bytes: [32]u8 = undefined;
    std.mem.writeInt(u256, &bytes, value, .big);
    var leading: usize = 0;
    for (text) |ch| {
        if (ch != '1') break;
        leading += 1;
    }
    var first: usize = 0;
    while (first < 32 and bytes[first] == 0) : (first += 1) {}
    if (leading + 32 - first != 25) return error.InvalidAddress;
    var raw: [25]u8 = @splat(0);
    @memcpy(raw[leading..], bytes[first..]);
    const check = btc.hash(raw[0..21]);
    if (!std.mem.eql(u8, raw[21..25], check[0..4])) return error.InvalidAddressChecksum;
    const pkh: u8 = if (network == .mainnet) 0 else 111;
    const sh: u8 = if (network == .mainnet) 5 else 196;
    var s: Script = .{};
    if (raw[0] == pkh) {
        s.len = 25;
        s.data[0] = 0x76;
        s.data[1] = 0xa9;
        s.data[2] = 20;
        @memcpy(s.data[3..23], raw[1..21]);
        s.data[23] = 0x88;
        s.data[24] = 0xac;
    } else if (raw[0] == sh) {
        s.len = 23;
        s.data[0] = 0xa9;
        s.data[1] = 20;
        @memcpy(s.data[2..22], raw[1..21]);
        s.data[22] = 0x87;
    } else return error.AddressNetworkMismatch;
    return s;
}
fn polymodStep(check: u32, value: u5) u32 {
    const top = check >> 25;
    var next = ((check & 0x1ffffff) << 5) ^ value;
    const generators = [_]u32{ 0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3 };
    for (generators, 0..) |g, i| {
        if ((top >> @as(u5, @intCast(i))) & 1 != 0) next ^= g;
    }
    return next;
}
fn witness(text: []const u8, network: Network) !Script {
    var lower: [90]u8 = undefined;
    var has_lower = false;
    var has_upper = false;
    for (text, 0..) |c, i| {
        if (c < 33 or c > 126) return error.InvalidAddress;
        if (std.ascii.isLower(c)) has_lower = true;
        if (std.ascii.isUpper(c)) has_upper = true;
        lower[i] = std.ascii.toLower(c);
    }
    if (has_lower and has_upper) return error.InvalidAddress;
    const bytes = lower[0..text.len];
    const sep = std.mem.lastIndexOfScalar(u8, bytes, '1') orelse return error.InvalidAddress;
    const hrp = switch (network) {
        .mainnet => "bc",
        .testnet => "tb",
        .regtest => "bcrt",
    };
    if (!std.mem.eql(u8, bytes[0..sep], hrp)) return error.AddressNetworkMismatch;
    if (bytes.len - sep < 8) return error.InvalidAddress;
    var check: u32 = 1;
    for (hrp) |ch| check = polymodStep(check, @intCast(ch >> 5));
    check = polymodStep(check, 0);
    for (hrp) |ch| check = polymodStep(check, @truncate(ch));
    const alphabet = "qpzry9x8gf2tvdw0s3jn54khce6mua7l";
    var words: [84]u5 = undefined;
    for (bytes[sep + 1 ..], 0..) |ch, i| {
        words[i] = @intCast(std.mem.indexOfScalar(u8, alphabet, ch) orelse return error.InvalidAddress);
        check = polymodStep(check, words[i]);
    }
    const version = words[0];
    if (version > 16 or check != (if (version == 0) @as(u32, 1) else 0x2bc830a3)) return error.InvalidAddressChecksum;
    var s: Script = .{};
    s.data[0] = if (version == 0) 0 else 0x50 + @as(u8, version);
    var acc: u32 = 0;
    var bits: u5 = 0;
    var len: usize = 0;
    for (words[1 .. bytes.len - sep - 7]) |word| {
        acc = ((acc << 5) | word) & 0xfff;
        bits += 5;
        if (bits >= 8) {
            bits -= 8;
            if (len >= 40) return error.InvalidAddress;
            s.data[2 + len] = @truncate(acc >> bits);
            len += 1;
        }
    }
    if (bits >= 5 or ((acc << @as(u5, @intCast(8 - @as(u6, bits)))) & 0xff) != 0 or len < 2 or (version == 0 and len != 20 and len != 32)) return error.InvalidAddress;
    s.data[1] = @intCast(len);
    s.len = @intCast(len + 2);
    return s;
}
test "base58 network and checksum" {
    const s = try decode("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", .mainnet);
    try std.testing.expectEqual(@as(u8, 25), s.len);
    try std.testing.expectError(error.AddressNetworkMismatch, decode("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", .regtest));
    try std.testing.expectError(error.InvalidAddressChecksum, decode("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNb", .mainnet));
}
test "BIP173 and BIP350 vectors" {
    const s = try decode("BC1QW508D6QEJXTDG4Y5R3ZARVARY0C5XW7KV8F3T4", .mainnet);
    try std.testing.expectEqual(@as(u8, 22), s.len);
    try std.testing.expectError(error.InvalidAddress, decode("bc1QW508D6QEJXTDG4Y5R3ZARVARY0C5XW7KV8F3T4", .mainnet));
    const tr = try decode("bc1p0xlxvlhemja6c4dqv22uapctqupfhlxm9h8z3k2e72q4k9hcz7vqzk5jj0", .mainnet);
    try std.testing.expectEqual(@as(u8, 34), tr.len);
    try std.testing.expectEqual(@as(u8, 0x51), tr.data[0]);
}
