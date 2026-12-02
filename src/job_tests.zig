const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const jobs = @import("job.zig");
const Job = jobs.Job;
const Config = @import("config.zig").Config;

pub fn setup() Config {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    return .{ .network = "regtest", .coinbase = .{ .address = "mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn", .message = "" } };
}
pub fn template() !std.json.Parsed(std.json.Value) {
    const now = @divFloor(rt.now(), 1000);
    const text = try rt.json(rt.alloc, .{ .height = 102, .bits = "207fffff", .target = "7fffff0000000000000000000000000000000000000000000000000000000000", .previousblockhash = "0000000000000000000000000000000000000000000000000000000000000001", .version = 0x20000000, .curtime = now, .mintime = now - 1, .coinbasevalue = 5000000000, .transactions = [_]u32{}, .weightlimit = 4000000, .sigoplimit = 80000 });
    defer rt.alloc.free(text);
    return rt.parse(rt.alloc, text);
}

test "notification work generation matches the coinbase used for share validation" {
    const c = setup();
    var parsed = try template();
    defer parsed.deinit();
    const j = try Job.fromGbt(&c, parsed.value, 1, null, "test");
    defer j.release();
    const fingerprint = j.fingerprint;
    try j.bindId(0x12345);
    try std.testing.expectEqualSlices(u8, &fingerprint, &j.fingerprint);
    for ([_]u64{ 0, 1, std.math.maxInt(u64) }) |generation| {
        var output = rt.List(u8).init(rt.alloc);
        defer output.deinit();
        try j.writeNotify(&output, 0xabcdef, generation, true);
        var message = try rt.parse(rt.alloc, output.items);
        defer message.deinit();
        const fields = rt.get(message.value, "params").array.items;
        try std.testing.expectEqualStrings("abcdef", fields[0].string);
        const prefix = try btc.decode(rt.alloc, fields[2].string);
        defer rt.alloc.free(prefix);
        const suffix = try btc.decode(rt.alloc, fields[3].string);
        defer rt.alloc.free(suffix);
        const ex1: [4]u8 = @splat(1);
        const ex2: [8]u8 = @splat(2);
        var buffer: [512]u8 = undefined;
        const cb = j.coinbaseWork(&ex1, &ex2, generation, &buffer);
        const advertised = try std.mem.concat(rt.alloc, u8, &.{ prefix, &ex1, &ex2, suffix });
        defer rt.alloc.free(advertised);
        try std.testing.expectEqualSlices(u8, advertised, cb);
        try std.testing.expectEqual(generation, std.mem.readInt(u64, cb[j.work_offset..][0..8], .little));
    }
}

test "GBT signed versions, required bits and local witness commitment validation" {
    const c = setup();
    var parsed = try template();
    defer parsed.deinit();
    const a = parsed.arena.allocator();
    try parsed.value.object.put(a, "version", .{ .integer = -2147483648 });
    const zero_pair: [64]u8 = @splat(0);
    const digest = btc.hash(&zero_pair);
    const suffix = try btc.hex(a, &digest);
    const commitment = try std.mem.concat(a, u8, &.{ "6a24aa21a9ed", suffix });
    try parsed.value.object.put(a, "default_witness_commitment", .{ .string = commitment });
    const j = try Job.fromGbt(&c, parsed.value, 1, null, "test");
    defer j.release();
    try std.testing.expectEqual(@as(u32, 0x80000000), j.version);
    try std.testing.expect(j.witness);
    try parsed.value.object.put(a, "vbrequired", .{ .integer = 1 });
    try std.testing.expectError(error.MissingRequiredVersion, Job.fromGbt(&c, parsed.value, 2, j.txs, "test"));
    try parsed.value.object.put(a, "vbrequired", .{ .integer = 0 });
    commitment[12] = if (commitment[12] == '0') '1' else '0';
    try std.testing.expectError(error.WitnessCommitmentMismatch, Job.fromGbt(&c, parsed.value, 3, j.txs, "test"));
}

test "transaction cache cannot hide changed payload, weight or sigops metadata" {
    _ = setup();
    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const raw = try btc.decode(a, "020000000101010101010101010101010101010101010101010101010101010101010101010000000000ffffffff010100000000000000015100000000");
    const info = try btc.transaction(raw);
    const tx = .{ .data = try btc.hex(a, raw), .txid = try btc.display(a, info.txid), .hash = try btc.display(a, info.wtxid), .weight = info.weight, .sigops = 4 };
    const text = try rt.json(a, .{tx});
    var parsed = try rt.parse(a, text);
    defer parsed.deinit();
    const old = try jobs.TxSet.fromJson(rt.alloc, parsed.value, null);
    defer old.release();
    const reused = try jobs.TxSet.fromJson(rt.alloc, parsed.value, old);
    try std.testing.expect(old == reused);
    reused.release();
    const object = &parsed.value.array.items[0].object;
    const data = try a.dupe(u8, rt.str(object.get("data").?));
    data[0] = '1';
    try object.put(a, "data", .{ .string = data });
    try std.testing.expectError(error.TransactionIdMismatch, jobs.TxSet.fromJson(rt.alloc, parsed.value, old));
    try object.put(a, "data", .{ .string = tx.data });
    try object.put(a, "weight", .{ .integer = @intCast(info.weight + 1) });
    try std.testing.expectError(error.TransactionWeightMismatch, jobs.TxSet.fromJson(rt.alloc, parsed.value, old));
    try object.put(a, "weight", .{ .integer = @intCast(info.weight) });
    try object.put(a, "sigops", .{ .integer = 80001 });
    try std.testing.expectError(error.InvalidTemplateMetadata, jobs.TxSet.fromJson(rt.alloc, parsed.value, old));
}

test "exact block weight and coinbase sigops respect GBT limits" {
    const c = setup();
    var parsed = try template();
    defer parsed.deinit();
    const a = parsed.arena.allocator();
    const j = try Job.fromGbt(&c, parsed.value, 1, null, "test");
    defer j.release();
    var cb: [512]u8 = undefined;
    const coinbase = j.coinbase(&@as([4]u8, @splat(0)), &@as([8]u8, @splat(0)), &cb);
    const block = try j.block(@splat(0), coinbase);
    defer rt.alloc.free(block);
    const weight = block.len * 4;
    try parsed.value.object.put(a, "weightlimit", .{ .integer = @intCast(weight) });
    const exact = try Job.fromGbt(&c, parsed.value, 2, j.txs, "test");
    exact.release();
    try parsed.value.object.put(a, "weightlimit", .{ .integer = @intCast(weight - 1) });
    try std.testing.expectError(error.BlockWeightExceeded, Job.fromGbt(&c, parsed.value, 3, j.txs, "test"));
    try parsed.value.object.put(a, "weightlimit", .{ .integer = 4000000 });
    try parsed.value.object.put(a, "sigoplimit", .{ .integer = 3 });
    try std.testing.expectError(error.BlockSigopsExceeded, Job.fromGbt(&c, parsed.value, 4, j.txs, "test"));
}

test "regtest fast jobs follow the 150 block subsidy interval" {
    const c = setup();
    const j = try Job.empty(&c, 1, 150, 0x20000000, 0x207fffff, 1, 1, @splat(0), "peer");
    defer j.release();
    try std.testing.expectEqual(@as(u64, 2500000000), j.value);
    var cb: [512]u8 = undefined;
    const coinbase = j.coinbase(&@as([4]u8, @splat(0)), &@as([8]u8, @splat(0)), &cb);
    var compact = rt.List(u8).init(rt.alloc);
    defer compact.deinit();
    try compact.appendNTimes(0, 88);
    try compact.appendSlice(&.{ 0, 1, 0 });
    try compact.appendSlice(coinbase);
    _ = try @import("p2p.zig").compactHeader(compact.items);
    try std.testing.expectError(error.Truncated, @import("p2p.zig").compactHeader(compact.items[0 .. compact.items.len - 1]));
    compact.items[90] = 1;
    try std.testing.expectError(error.InvalidCompactBlockIndex, @import("p2p.zig").compactHeader(compact.items));
}
