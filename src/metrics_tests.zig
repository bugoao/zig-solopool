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
    stats.share(1002, 64, 96, @splat(2), false, 100);
    stats.block(@splat(1), 102, .{ .agent = metrics.Label.init("Bitaxe/1.0"), .ex1 = metrics.Label.init("01020304") }, "queued", false);

    const best_share = try stats.bestShareChart(a);
    try std.testing.expectEqual(@as(usize, 48), best_share.len);
    try std.testing.expectEqualStrings("OtherMiner/2.0", stats.best_share_agent.text());
    var best_bucket_diff: f64 = 0;
    for (stats.best_share_buckets) |bucket| best_bucket_diff = @max(best_bucket_diff, bucket.difficulty);
    try std.testing.expectEqual(@as(f64, 96), best_bucket_diff);

    try expectPublicRows(a, try stats.workers(a, false));
    const shares = try stats.shares(a);
    try expectPublicRows(a, shares);
    try std.testing.expectEqualStrings("Bitaxe/1.0", shares[1].userAgent);
    try std.testing.expectEqualStrings("01020304", shares[1].extranonce1);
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
    try std.testing.expectEqualStrings("01020304", (try stats.shares(a))[1].extranonce1);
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

test "legacy metrics snapshots load with empty best share buckets" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "legacy-stats.json" });
    defer rt.alloc.free(path);
    const snapshot = try rt.alloc.dupe(u8, "{\"version\":1,\"totals\":{},\"workers\":[],\"blocks\":[],\"chart\":[]}");
    defer rt.alloc.free(snapshot);
    try rt.atomicFile(path, snapshot);

    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try restored.load(path);
    for (restored.best_share_buckets) |bucket| {
        try std.testing.expectEqual(@as(i64, 0), bucket.epoch);
        try std.testing.expectEqual(@as(f64, 0), bucket.difficulty);
    }
}

test "metrics persistence prunes chart points older than one day" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "old-chart.json" });
    defer rt.alloc.free(path);
    const now = rt.now();
    const points = [_]metrics.Point{
        .{ .time = now - 25 * 60 * 60 * 1000, .hashrate = 1, .workers = 1 },
        .{ .time = now - 60 * 60 * 1000, .hashrate = 2, .workers = 2 },
        .{ .time = now, .hashrate = 3, .workers = 3 },
    };
    const best: [48]metrics.BestShareBucket = @splat(.{});
    const old = try rt.json(rt.alloc, .{ .version = 2, .totals = metrics.Totals{}, .chart = points, .best_share = best, .best_share_agent = "" });
    defer rt.alloc.free(old);
    try rt.atomicFile(path, old);
    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try restored.load(path);
    try std.testing.expectEqual(@as(usize, 2), restored.points.items.len);
    try std.testing.expectEqual(now - 60 * 60 * 1000, restored.points.items[0].time);
}

test "stats persistence keeps totals and charts without session details" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    for (1..5002) |id| {
        var ex1: [16]u8 = undefined;
        try stats.connect(id, "worker", "Miner/1.0", try std.fmt.bufPrint(&ex1, "{x:0>8}", .{id}), 32);
    }
    try std.testing.expectEqual(@as(usize, 5001), stats.stats().connections);
    const share_epoch = @divFloor(rt.now(), 30 * 60 * 1000);
    stats.best_share_buckets[@intCast(@mod(share_epoch, 48))] = .{ .epoch = share_epoch, .difficulty = 1234567 };
    stats.best_share_agent = metrics.Label.init("NiceHash/1.0.0");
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
    try std.testing.expectEqual(@as(usize, 0), restored.workers_map.count());
    try std.testing.expectEqual(@as(usize, 0), restored.stats().connections);
    const share_points = try restored.bestShareChart(rt.alloc);
    defer rt.alloc.free(share_points);
    try std.testing.expectEqual(@as(usize, 48), share_points.len);
    try std.testing.expectEqual(@as(f64, 1234567), restored.best_share_buckets[@intCast(@mod(share_epoch, 48))].difficulty);
    try std.testing.expectEqualStrings("NiceHash/1.0.0", restored.best_share_agent.text());
    for (share_points[1..], 1..) |point, index| {
        try std.testing.expect(point.time > share_points[index - 1].time);
    }
    const saved_bytes = try rt.readFile(rt.alloc, path, 1024 * 1024);
    defer rt.alloc.free(saved_bytes);
    try std.testing.expect(std.mem.indexOf(u8, saved_bytes, "\"workers\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, saved_bytes, "\"blocks\"") != null);
}

test "block history when restarted preserves public fields and counts retries once" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "blocks.json" });
    defer rt.alloc.free(path);
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    const identity: metrics.Identity = .{ .agent = metrics.Label.init("Miner/1.0"), .ex1 = metrics.Label.init("00000001") };
    stats.block(@splat(7), 100, identity, "queued", false);
    stats.block(@splat(8), 101, identity, "accepted", true);
    try stats.save(path);
    const bytes = try rt.readFile(rt.alloc, path, 1024 * 1024);
    defer rt.alloc.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "\"data\"") == null);
    try std.testing.expect(bytes.len < 4096);
    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try restored.load(path);
    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const before = try stats.blocks(arena.allocator());
    const after = try restored.blocks(arena.allocator());
    try std.testing.expectEqualStrings(try rt.json(arena.allocator(), before), try rt.json(arena.allocator(), after));
    restored.block(@splat(7), 100, .{}, "accepted", true);
    restored.block(@splat(7), 100, .{}, "accepted", true);
    try std.testing.expectEqual(@as(u64, 2), restored.stats().totals.blocks_found);
    try std.testing.expectEqual(@as(u64, 2), restored.stats().totals.blocks_accepted);
}

test "block persistence when snapshot is invalid rejects before changing totals" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "invalid.json" });
    defer rt.alloc.free(path);
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    stats.block(@splat(1), 1, .{}, "accepted", true);
    try stats.save(path);
    const bytes = try rt.readFileUnbounded(rt.alloc, path);
    defer rt.alloc.free(bytes);
    var root = try rt.parse(rt.alloc, bytes);
    defer root.deinit();
    root.value.object.getPtr("blocks").?.array.items[0].object.getPtr("hash").?.* = .{ .string = "../invalid" };
    const invalid = try rt.json(rt.alloc, root.value);
    defer rt.alloc.free(invalid);
    try rt.atomicFile(path, invalid);
    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try std.testing.expectError(error.InvalidStatsSnapshot, restored.load(path));
    try std.testing.expectEqual(@as(u64, 0), restored.stats().totals.blocks_found);
    try std.testing.expectEqual(@as(usize, 0), restored.blocks_list.items.len);
}
