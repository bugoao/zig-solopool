const std = @import("std");
const rt = @import("runtime.zig");
const metrics = @import("metrics.zig");

const private_name = "bc1qprivatepayoutaddress.worker";

fn expectPublicRows(a: std.mem.Allocator, rows: anytype) !void {
    const encoded = try rt.json(a, rows);
    try std.testing.expect(std.mem.indexOf(u8, encoded, private_name) == null);
    var parsed = try rt.parse(a, encoded);
    defer parsed.deinit();
    try std.testing.expect(parsed.value.array.items.len > 0);
    for (parsed.value.array.items) |row| {
        for ([_][]const u8{ "name", "worker", "sessionId", "peer", "ip" }) |key| {
            try std.testing.expect(!row.object.contains(key));
        }
        try std.testing.expect(row.object.contains("userAgent"));
        try std.testing.expect(row.object.contains("extranonce1"));
    }
}

test "public miner metrics expose UA and en1 without usernames or session IDs" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.connect(1001, private_name, "Bitaxe/1.0", "01020304", 32);
    try stats.connect(1002, private_name, "OtherMiner/2.0", "05060708", 64);
    stats.share(1001, 32, 48, @splat(1), true, 100);
    stats.block(@splat(1), 102, .{ .agent = metrics.Label.init("Bitaxe/1.0"), .ex1 = metrics.Label.init("01020304") }, "queued", false);

    try expectPublicRows(a, try stats.workers(a, false));
    const shares = try stats.shares(a);
    try expectPublicRows(a, shares);
    try std.testing.expectEqualStrings("Bitaxe/1.0", shares[0].userAgent);
    try std.testing.expectEqualStrings("01020304", shares[0].extranonce1);
    try expectPublicRows(a, try stats.blocks(a));

    const selected = try stats.clientWorkers(a, private_name, 1002);
    try std.testing.expectEqual(@as(usize, 1), selected.len);
    try std.testing.expectEqualStrings("05060708", selected[0].extranonce1);
    try expectPublicRows(a, selected);
    try std.testing.expectEqual(@as(usize, 2), (try stats.clientWorkers(a, private_name, null)).len);
    try std.testing.expectEqual(@as(usize, 0), (try stats.clientWorkers(a, "missing.worker", null)).len);

    _ = stats.disconnect(1001);
    try std.testing.expectEqual(@as(usize, 1), (try stats.workers(a, true)).len);
    // History must retain the submitting connection's identity after it is evicted.
    try std.testing.expect(stats.workers_map.remove(1001));
    try stats.connect(1001, private_name, "ReconnectedMiner/3.0", "090a0b0c", 128);
    try std.testing.expectEqualStrings("01020304", (try stats.shares(a))[0].extranonce1);
    stats.block(@splat(1), 102, .{}, "accepted", true);
    const blocks = try stats.blocks(a);
    try std.testing.expectEqualStrings("Bitaxe/1.0", blocks[0].userAgent);
    try std.testing.expectEqualStrings("01020304", blocks[0].extranonce1);
    try std.testing.expectEqual(@as(u64, 1), stats.stats().totals.blocks_accepted);
}

test "legacy block snapshots remain readable without publishing their worker labels" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const legacy = try rt.json(a, .{ .hash = @as([32]u8, @splat(2)), .height = @as(u32, 103), .worker = metrics.Label.init(private_name), .time = @as(i64, 1000), .result = metrics.Label.init("accepted"), .accepted = true });
    var parsed = try std.json.parseFromSlice(metrics.Block, a, legacy, .{});
    defer parsed.deinit();
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.blocks_list.append(parsed.value);
    const blocks = try stats.blocks(a);
    try expectPublicRows(a, blocks);
    try std.testing.expectEqualStrings("", blocks[0].userAgent);
    try std.testing.expectEqualStrings("", blocks[0].extranonce1);

    const identity: metrics.Identity = .{ .agent = metrics.Label.init("Bitaxe/1.0"), .ex1 = metrics.Label.init("01020304") };
    const saved = try rt.json(a, metrics.Block{ .hash = @splat(3), .height = 104, .identity = identity, .time = 2000, .result = metrics.Label.init("queued") });
    var restored = try std.json.parseFromSlice(metrics.Block, a, saved, .{});
    defer restored.deinit();
    try std.testing.expectEqualStrings("Bitaxe/1.0", restored.value.identity.agent.text());
    try std.testing.expectEqualStrings("01020304", restored.value.identity.ex1.text());
}

test "more than 4096 active workers can authorize and restore their statistics" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    for (1..5002) |id| {
        var ex1: [16]u8 = undefined;
        try stats.connect(id, "worker", "Miner/1.0", try std.fmt.bufPrint(&ex1, "{x:0>8}", .{id}), 32);
    }
    try std.testing.expectEqual(@as(usize, 5001), stats.stats().connections);
    _ = stats.disconnect(1);
    try stats.connect(5002, "worker", "Miner/1.0", "0000138a", 32);
    try std.testing.expectEqual(@as(usize, 5001), stats.stats().connections);
    try std.testing.expect(!stats.workers_map.contains(1));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "stats.json" });
    defer rt.alloc.free(path);
    try stats.save(path);
    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try restored.load(path);
    try std.testing.expectEqual(@as(u32, 5001), restored.workers_map.count());
    try std.testing.expectEqual(@as(usize, 0), restored.stats().connections);
    try stats.connect(5003, "worker", "Miner/1.0", "0000138b", 32);
    try std.testing.expectEqual(@as(usize, 5002), stats.stats().connections);
}
