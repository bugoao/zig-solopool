const std = @import("std");
const Allocator = std.mem.Allocator;
pub const Hash = [32]u8;
pub const diff_one: u256 = @as(u256, 0xffff) << 208;
pub fn hash(bytes: []const u8) Hash {
    var first: Hash = undefined;
    var second: Hash = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &first, .{});
    std.crypto.hash.sha2.Sha256.hash(&first, &second, .{});
    return second;
}
pub fn hex(a: Allocator, bytes: []const u8) ![]u8 {
    const out = try a.alloc(u8, bytes.len * 2);
    hexInto(out, bytes);
    return out;
}
pub fn hexInto(out: []u8, bytes: []const u8) void {
    std.debug.assert(out.len == bytes.len * 2);
    const alphabet = "0123456789abcdef";
    for (bytes, 0..) |b, i| {
        out[i * 2] = alphabet[b >> 4];
        out[i * 2 + 1] = alphabet[b & 15];
    }
}
pub fn unhex(out: []u8, text: []const u8) !void {
    if (text.len != out.len * 2) return error.InvalidHex;
    for (out, 0..) |*b, i| b.* = (try nibble(text[2 * i])) * 16 + try nibble(text[2 * i + 1]);
}
fn nibble(c: u8) !u8 {
    return switch (c) {
        '0'...'9' => c - '0',
        'a'...'f' => c - 'a' + 10,
        'A'...'F' => c - 'A' + 10,
        else => error.InvalidHex,
    };
}
pub fn decode(a: Allocator, text: []const u8) ![]u8 {
    if (text.len % 2 != 0) return error.InvalidHex;
    const out = try a.alloc(u8, text.len / 2);
    errdefer a.free(out);
    try unhex(out, text);
    return out;
}
pub fn parse32(text: []const u8) !u32 {
    var bytes: [4]u8 = undefined;
    try unhex(&bytes, text);
    return std.mem.readInt(u32, &bytes, .big);
}
pub fn hashFromDisplay(text: []const u8) !Hash {
    var out: Hash = undefined;
    try unhex(&out, text);
    std.mem.reverse(u8, &out);
    return out;
}
pub fn display(a: Allocator, h: Hash) ![]u8 {
    var out = h;
    std.mem.reverse(u8, &out);
    return hex(a, &out);
}
pub fn target(bits: u32) !u256 {
    const exponent = bits >> 24;
    const mantissa = bits & 0x7fffff;
    if (mantissa == 0 or bits & 0x800000 != 0 or exponent > 34) return error.InvalidTarget;
    const wide: u512 = if (exponent <= 3) @as(u512, mantissa) >> @intCast(8 * (3 - exponent)) else @as(u512, mantissa) << @intCast(8 * (exponent - 3));
    if (wide == 0 or wide > std.math.maxInt(u256)) return error.InvalidTarget;
    return @intCast(wide);
}
/// Exact floor(diff1 / IEEE754 difficulty), including fractional difficulty.
pub fn shareTarget(diff: f64) !u256 {
    if (!std.math.isFinite(diff) or diff <= 0) return error.InvalidDifficulty;
    if (diff < @as(f64, @floatFromInt(diff_one)) / @as(f64, @floatFromInt(std.math.maxInt(u256)))) return std.math.maxInt(u256);
    const bits: u64 = @bitCast(diff);
    const mantissa: u512 = (bits & 0xfffffffffffff) | 0x10000000000000;
    const exponent: i32 = @as(i32, @intCast((bits >> 52) & 0x7ff)) - 1023 - 52;
    const value = if (exponent < 0) (@as(u512, diff_one) << @as(u9, @intCast(-exponent))) / mantissa else @as(u512, diff_one) / (mantissa << @as(u9, @intCast(@min(exponent, 459))));
    return @intCast(@min(value, std.math.maxInt(u256)));
}
pub fn meets(h: Hash, t: u256) bool {
    return std.mem.readInt(u256, &h, .little) <= t;
}
pub fn difficulty(h: Hash) f64 {
    const n = std.mem.readInt(u256, &h, .little);
    return @as(f64, @floatFromInt(diff_one)) / @as(f64, @floatFromInt(@max(n, 1)));
}
pub fn putVar(out: []u8, n: u64) usize {
    if (n < 253) {
        out[0] = @intCast(n);
        return 1;
    }
    if (n <= 0xffff) {
        out[0] = 253;
        std.mem.writeInt(u16, out[1..3], @intCast(n), .little);
        return 3;
    }
    if (n <= 0xffffffff) {
        out[0] = 254;
        std.mem.writeInt(u32, out[1..5], @intCast(n), .little);
        return 5;
    }
    out[0] = 255;
    std.mem.writeInt(u64, out[1..9], n, .little);
    return 9;
}
pub const Cursor = struct {
    bytes: []const u8,
    pos: usize = 0,
    pub fn take(c: *Cursor, n: usize) ![]const u8 {
        if (n > c.bytes.len - c.pos) return error.Truncated;
        const s = c.bytes[c.pos..][0..n];
        c.pos += n;
        return s;
    }
    pub fn byte(c: *Cursor) !u8 {
        return (try c.take(1))[0];
    }
    pub fn compact(c: *Cursor) !u64 {
        const prefix = try c.byte();
        if (prefix < 253) return prefix;
        const n: u64 = switch (prefix) {
            253 => std.mem.readInt(u16, (try c.take(2))[0..2], .little),
            254 => std.mem.readInt(u32, (try c.take(4))[0..4], .little),
            else => std.mem.readInt(u64, (try c.take(8))[0..8], .little),
        };
        if (n < 253 or (prefix > 253 and n <= 0xffff) or (prefix == 255 and n <= 0xffffffff)) return error.NonCanonicalCompactSize;
        return n;
    }
};
pub const TxInfo = struct { txid: Hash, wtxid: Hash, weight: usize, witness: bool, size: usize };
pub fn transaction(bytes: []const u8) !TxInfo {
    const info = try transactionPrefix(bytes);
    if (info.size != bytes.len) return error.TrailingBytes;
    return info;
}
/// Decode one transaction inside a larger message, without accepting a partial
/// transaction or hashing the following prefilled transactions as witness data.
pub fn transactionPrefix(bytes: []const u8) !TxInfo {
    var c: Cursor = .{ .bytes = bytes };
    _ = try c.take(4);
    const has_witness = bytes.len > 6 and bytes[4] == 0 and bytes[5] != 0;
    if (has_witness) {
        _ = try c.take(2);
        if (bytes[5] != 1) return error.InvalidWitnessFlag;
    }
    const vin_start = c.pos;
    const inputs = try c.compact();
    if (inputs == 0 or inputs > 100000) return error.InvalidTransaction;
    var i: usize = 0;
    while (i < inputs) : (i += 1) {
        _ = try c.take(36);
        const len = try c.compact();
        _ = try c.take(std.math.cast(usize, len) orelse return error.InvalidTransaction);
        _ = try c.take(4);
    }
    const outputs = try c.compact();
    if (outputs > 100000) return error.InvalidTransaction;
    i = 0;
    while (i < outputs) : (i += 1) {
        _ = try c.take(8);
        const len = try c.compact();
        _ = try c.take(std.math.cast(usize, len) orelse return error.InvalidTransaction);
    }
    const witness_start = c.pos;
    if (has_witness) {
        i = 0;
        while (i < inputs) : (i += 1) {
            const count = try c.compact();
            if (count > 100000) return error.InvalidTransaction;
            var j: usize = 0;
            while (j < count) : (j += 1) {
                const len = try c.compact();
                _ = try c.take(std.math.cast(usize, len) orelse return error.InvalidTransaction);
            }
        }
    }
    const lock = try c.take(4);
    var sha = std.crypto.hash.sha2.Sha256.init(.{});
    sha.update(bytes[0..4]);
    sha.update(bytes[vin_start..witness_start]);
    sha.update(lock);
    var first: Hash = undefined;
    sha.final(&first);
    var txid: Hash = undefined;
    std.crypto.hash.sha2.Sha256.hash(&first, &txid, .{});
    const stripped = 4 + witness_start - vin_start + 4;
    return .{ .txid = txid, .wtxid = if (has_witness) hash(bytes[0..c.pos]) else txid, .weight = stripped * 3 + c.pos, .witness = has_witness, .size = c.pos };
}
pub fn branches(a: Allocator, txids: []const Hash) ![]Hash {
    if (txids.len == 0) return a.alloc(Hash, 0);
    const nodes = try a.alloc(Hash, txids.len + 2);
    defer a.free(nodes);
    nodes[0] = @splat(0);
    @memcpy(nodes[1..][0..txids.len], txids);
    var count = txids.len + 1;
    var result = std.array_list.Managed(Hash).init(a);
    errdefer result.deinit();
    while (count > 1) {
        try result.append(nodes[1]);
        if (count % 2 == 1) nodes[count] = nodes[count - 1];
        var i: usize = 0;
        while (i < count) : (i += 2) {
            var pair: [64]u8 = undefined;
            @memcpy(pair[0..32], &nodes[i]);
            @memcpy(pair[32..64], &nodes[i + 1]);
            nodes[i / 2] = hash(&pair);
        }
        count = (count + 1) / 2;
    }
    return result.toOwnedSlice();
}
pub fn merkle(coinbase: []const u8, branch: []const Hash) Hash {
    var root = hash(coinbase);
    for (branch) |b| {
        var pair: [64]u8 = undefined;
        @memcpy(pair[0..32], &root);
        @memcpy(pair[32..64], &b);
        root = hash(&pair);
    }
    return root;
}
pub fn header(version: u32, prev: Hash, root: Hash, time: u32, bits: u32, nonce: u32) [80]u8 {
    var out: [80]u8 = undefined;
    std.mem.writeInt(u32, out[0..4], version, .little);
    @memcpy(out[4..36], &prev);
    @memcpy(out[36..68], &root);
    std.mem.writeInt(u32, out[68..72], time, .little);
    std.mem.writeInt(u32, out[72..76], bits, .little);
    std.mem.writeInt(u32, out[76..80], nonce, .little);
    return out;
}
/// Minimal ScriptNum push, including OP_1..OP_16 (BIP34).
pub fn heightScript(out: []u8, height: u32) usize {
    if (height == 0) {
        out[0] = 0;
        return 1;
    }
    if (height <= 16) {
        out[0] = 0x50 + @as(u8, @intCast(height));
        return 1;
    }
    var value = height;
    var n: usize = 1;
    while (value > 0) : (n += 1) {
        out[n] = @truncate(value);
        value >>= 8;
    }
    if (out[n - 1] & 0x80 != 0) {
        out[n] = 0;
        n += 1;
    }
    out[0] = @intCast(n - 1);
    return n;
}

const test_legacy_transaction_hex = "020000000101010101010101010101010101010101010101010101010101010101010101010000000000ffffffff010100000000000000015100000000";

test "legacy transactions when decoded preserve their hashes size and weight" {
    const a = std.testing.allocator;
    const raw = try decode(a, test_legacy_transaction_hex);
    defer a.free(raw);
    const info = try transaction(raw);
    const expected = hash(raw);
    try std.testing.expectEqualSlices(u8, &expected, &info.txid);
    try std.testing.expectEqualSlices(u8, &expected, &info.wtxid);
    try std.testing.expectEqual(raw.len, info.size);
    try std.testing.expectEqual(raw.len * 4, info.weight);
    try std.testing.expect(!info.witness);
}

test "witness transactions when decoded hash their stripped and complete serializations" {
    const a = std.testing.allocator;
    const stripped = try decode(a, test_legacy_transaction_hex);
    defer a.free(stripped);
    const raw = try std.mem.concat(a, u8, &.{ stripped[0..4], "\x00\x01", stripped[4 .. stripped.len - 4], "\x01\x02\xaa\x55", stripped[stripped.len - 4 ..] });
    defer a.free(raw);
    const info = try transaction(raw);
    const expected_txid = hash(stripped);
    const expected_wtxid = hash(raw);
    try std.testing.expectEqualSlices(u8, &expected_txid, &info.txid);
    try std.testing.expectEqualSlices(u8, &expected_wtxid, &info.wtxid);
    try std.testing.expect(!std.mem.eql(u8, &info.txid, &info.wtxid));
    try std.testing.expectEqual(raw.len, info.size);
    try std.testing.expectEqual(stripped.len * 3 + raw.len, info.weight);
    try std.testing.expect(info.witness);
}

test "transaction prefixes when followed by another transaction exclude its bytes" {
    const a = std.testing.allocator;
    const stripped = try decode(a, test_legacy_transaction_hex);
    defer a.free(stripped);
    const witness = try std.mem.concat(a, u8, &.{ stripped[0..4], "\x00\x01", stripped[4 .. stripped.len - 4], "\x01\x02\xaa\x55", stripped[stripped.len - 4 ..] });
    defer a.free(witness);
    const expected_txid = hash(stripped);
    for ([_][]const u8{ stripped, witness }) |first| {
        const joined = try std.mem.concat(a, u8, &.{ first, stripped });
        defer a.free(joined);
        const info = try transactionPrefix(joined);
        const expected_wtxid = hash(first);
        try std.testing.expectEqualSlices(u8, &expected_txid, &info.txid);
        try std.testing.expectEqualSlices(u8, &expected_wtxid, &info.wtxid);
        try std.testing.expectEqual(first.len, info.size);
        try std.testing.expectEqual(stripped.len * 3 + first.len, info.weight);
        try std.testing.expectEqual(first.len != stripped.len, info.witness);
        try std.testing.expectError(error.TrailingBytes, transaction(joined));
        try std.testing.expectError(error.Truncated, transactionPrefix(joined[0 .. first.len - 1]));
    }
}

test "genesis header and exact target" {
    const a = std.testing.allocator;
    const bytes = try decode(a, "0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4a29ab5f49ffff001d1dac2b7c");
    defer a.free(bytes);
    const text = try display(a, hash(bytes));
    defer a.free(text);
    try std.testing.expectEqualStrings("000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f", text);
    try std.testing.expectEqual(diff_one, try target(0x1d00ffff));
    try std.testing.expectEqual(diff_one, try shareTarget(1));
    try std.testing.expectEqual(diff_one / 2, try shareTarget(2));
    try std.testing.expectEqual(diff_one * 2, try shareTarget(0.5));
    try std.testing.expectError(error.InvalidTarget, target(0x1d80ffff));
    try std.testing.expectError(error.InvalidTarget, target(0x2300ffff));
    try std.testing.expectEqual(std.math.maxInt(u256), try shareTarget(1e-12));
}
test "canonical compact size and height pushes" {
    var b: [12]u8 = undefined;
    for ([_]u64{ 0, 252, 253, 65535, 65536, 0xffffffff, 0x100000000 }) |n| {
        const len = putVar(&b, n);
        var c: Cursor = .{ .bytes = b[0..len] };
        try std.testing.expectEqual(n, try c.compact());
    }
    var c: Cursor = .{ .bytes = &.{ 253, 1, 0 } };
    try std.testing.expectError(error.NonCanonicalCompactSize, c.compact());
    try std.testing.expectEqual(@as(usize, 1), heightScript(&b, 1));
    try std.testing.expectEqual(@as(u8, 0x51), b[0]);
    try std.testing.expectEqual(@as(usize, 3), heightScript(&b, 128));
    try std.testing.expectEqualSlices(u8, &.{ 2, 128, 0 }, b[0..3]);
}
