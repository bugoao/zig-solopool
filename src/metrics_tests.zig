const std = @import("std");
const rt = @import("runtime.zig");
const metrics = @import("metrics.zig");

const private_name = "bc1qprivatepayoutaddress.worker";

const LockCheckingAllocator = struct {
    backing: std.mem.Allocator,
    mutex: *rt.Mutex,
    locked_calls: usize = 0,
    max_allocation_bytes: usize = std.math.maxInt(usize),
    grow: ?struct { stats: *metrics.Metrics, operation: enum { workers, blocks } } = null,
    grow_points: bool = false,
    growth_failed: bool = false,

    fn allocator(checker: *LockCheckingAllocator) std.mem.Allocator {
        return .{ .ptr = checker, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn observe(checker: *LockCheckingAllocator) void {
        if (checker.mutex.inner.tryLock()) {
            checker.mutex.unlock();
            if (checker.grow) |growth| {
                checker.grow = null;
                for (2..34) |id| switch (growth.operation) {
                    .workers => growth.stats.connect(id, "worker", "Miner/2.0", "00000002", 64) catch {
                        checker.growth_failed = true;
                    },
                    .blocks => {
                        const hash: [32]u8 = @splat(@intCast(id));
                        growth.stats.block(hash, @intCast(id), .{}, "queued", false);
                        if (checker.grow_points) growth.stats.sample();
                    },
                };
            }
        } else checker.locked_calls += 1;
    }

    fn alloc(context: *anyopaque, len: usize, alignment: std.mem.Alignment, return_address: usize) ?[*]u8 {
        const checker: *LockCheckingAllocator = @ptrCast(@alignCast(context));
        checker.observe();
        if (len > checker.max_allocation_bytes) return null;
        return checker.backing.rawAlloc(len, alignment, return_address);
    }

    fn resize(context: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, return_address: usize) bool {
        const checker: *LockCheckingAllocator = @ptrCast(@alignCast(context));
        checker.observe();
        if (len > checker.max_allocation_bytes) return false;
        return checker.backing.rawResize(memory, alignment, len, return_address);
    }

    fn remap(context: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, return_address: usize) ?[*]u8 {
        const checker: *LockCheckingAllocator = @ptrCast(@alignCast(context));
        checker.observe();
        if (len > checker.max_allocation_bytes) return null;
        return checker.backing.rawRemap(memory, alignment, len, return_address);
    }

    fn free(context: *anyopaque, memory: []u8, alignment: std.mem.Alignment, return_address: usize) void {
        const checker: *LockCheckingAllocator = @ptrCast(@alignCast(context));
        checker.observe();
        checker.backing.rawFree(memory, alignment, return_address);
    }
};

const SnapshotOperation = enum { workers, shares, blocks, worker_chart, save };

fn expectUnlockedSnapshotAllocations(comptime operation: SnapshotOperation) !void {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.connect(1, "worker", "Miner/1.0", "00000001", 32);
    stats.share(1, 32, 64, @splat(1), false, 100);
    stats.block(@splat(2), 100, .{ .agent = metrics.Label.init("Miner/1.0"), .ex1 = metrics.Label.init("00000001") }, "queued", false);
    stats.sample();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(std.testing.allocator, &.{ ".zig-cache", "tmp", &tmp.sub_path, "unlocked-stats.json" });
    defer std.testing.allocator.free(path);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var checker: LockCheckingAllocator = .{ .backing = arena.allocator(), .mutex = &stats.mutex };
    const a = checker.allocator();
    rt.alloc = a;
    defer rt.alloc = std.testing.allocator;
    switch (operation) {
        .workers => _ = try stats.workers(a, false),
        .shares => _ = try stats.shares(a),
        .blocks => _ = try stats.blocks(a),
        .worker_chart => _ = try stats.workerChart(a, "worker", null),
        .save => try stats.save(path),
    }
    try std.testing.expectEqual(@as(usize, 0), checker.locked_calls);
}

test "worker snapshots when queried allocate outside the metrics lock" {
    try expectUnlockedSnapshotAllocations(.workers);
}

test "share snapshots when queried allocate outside the metrics lock" {
    try expectUnlockedSnapshotAllocations(.shares);
}

test "block snapshots when queried allocate outside the metrics lock" {
    try expectUnlockedSnapshotAllocations(.blocks);
}

test "worker chart when queried allocates outside the metrics lock" {
    try expectUnlockedSnapshotAllocations(.worker_chart);
}

test "metrics persistence when saved allocates outside the metrics lock" {
    try expectUnlockedSnapshotAllocations(.save);
}

test "worker chart when sessions share a name aggregates only the selected buckets" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.connect(1, "worker", "Miner/1.0", "00000001", 32);
    try stats.connect(2, "worker", "Miner/2.0", "00000002", 64);
    try stats.connect(3, "other", "Miner/3.0", "00000003", 128);
    _ = stats.disconnect(2);
    const epoch = @divFloor(rt.now(), 5000);
    const tick = epoch - 3;
    const slot: usize = @intCast(@mod(tick, 121));
    stats.workers_map.getPtr(1).?.buckets[slot] = .{ .epoch = tick, .work = 32 };
    stats.workers_map.getPtr(2).?.buckets[slot] = .{ .epoch = tick, .work = 64 };
    stats.workers_map.getPtr(3).?.buckets[slot] = .{ .epoch = tick, .work = 128 };
    stats.workers_map.getPtr(1).?.buckets[@intCast(@mod(epoch - 1000, 121))] = .{ .epoch = epoch - 1000, .work = 1000 };
    stats.workers_map.getPtr(1).?.buckets[@intCast(@mod(epoch + 1000, 121))] = .{ .epoch = epoch + 1000, .work = 2000 };
    const all = try stats.workerChart(a, "worker", null);
    const selected = try stats.workerChart(a, "worker", 2);
    const missing = try stats.workerChart(a, "missing", null);
    try std.testing.expectEqual(@as(usize, 120), all.len);
    var saw_tick = false;
    for (all) |point| {
        try std.testing.expectEqual(@as(usize, 1), point.workers);
        if (point.time == tick * 5000) {
            saw_tick = true;
            try std.testing.expectEqual(@as(f64, 96) * 4294967296.0 / 5, point.hashrate);
        } else {
            try std.testing.expectEqual(@as(f64, 0), point.hashrate);
        }
    }
    try std.testing.expect(saw_tick);
    for (selected) |point| {
        try std.testing.expectEqual(@as(usize, 0), point.workers);
        try std.testing.expectEqual(if (point.time == tick * 5000) @as(f64, 64) * 4294967296.0 / 5 else @as(f64, 0), point.hashrate);
    }
    for (missing) |point| {
        try std.testing.expectEqual(@as(usize, 0), point.workers);
        try std.testing.expectEqual(@as(f64, 0), point.hashrate);
    }
}

test "metric snapshots when source identities change keep their original owned values" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.connect(1, private_name, "OriginalMiner", "00000001", 32);
    stats.share(1, 32, 64, @splat(1), false, 100);
    stats.block(@splat(2), 100, .{ .agent = metrics.Label.init("OriginalMiner"), .ex1 = metrics.Label.init("00000001") }, "queued", false);
    const workers = try stats.workers(a, false);
    const shares = try stats.shares(a);
    const blocks = try stats.blocks(a);
    stats.workers_map.getPtr(1).?.agent = metrics.Label.init("ReplacementMiner");
    stats.workers_map.getPtr(1).?.ex1 = metrics.Label.init("ffffffff");
    for (0..129) |_| stats.share(1, 32, 128, @splat(3), false, 100);
    stats.block(@splat(2), 100, .{ .agent = metrics.Label.init("ReplacementMiner"), .ex1 = metrics.Label.init("ffffffff") }, "accepted", true);
    try std.testing.expectEqualStrings("OriginalMiner", workers[0].userAgent);
    try std.testing.expectEqualStrings("00000001", workers[0].extranonce1);
    try std.testing.expectEqualStrings("OriginalMiner", shares[0].userAgent);
    try std.testing.expectEqualStrings("00000001", shares[0].extranonce1);
    try std.testing.expectEqualStrings("OriginalMiner", blocks[0].userAgent);
    try std.testing.expectEqualStrings("00000001", blocks[0].extranonce1);
    try std.testing.expectEqualStrings("queued", blocks[0].result);
    try std.testing.expect(!blocks[0].accepted);
    try expectPublicRows(a, workers);
    try expectPublicRows(a, shares);
    try expectPublicRows(a, blocks);
}

test "worker snapshots when records grow between locks include the new records" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.connect(1, "worker", "Miner/1.0", "00000001", 32);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var checker: LockCheckingAllocator = .{ .backing = arena.allocator(), .mutex = &stats.mutex, .grow = .{ .stats = &stats, .operation = .workers } };
    rt.alloc = checker.allocator();
    defer rt.alloc = std.testing.allocator;
    const rows = try stats.workers(checker.allocator(), false);
    try std.testing.expectEqual(@as(usize, 33), rows.len);
    try std.testing.expectEqual(@as(usize, 0), checker.locked_calls);
    try std.testing.expect(!checker.growth_failed);
}

test "worker snapshots when no workers match need no temporary allocation" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    try stats.connect(1, "worker", "Miner/1.0", "00000001", 32);
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    rt.alloc = failing.allocator();
    defer rt.alloc = std.testing.allocator;
    const rows = try stats.clientWorkers(std.testing.allocator, "missing", null);
    defer std.testing.allocator.free(rows);
    try std.testing.expectEqual(@as(usize, 0), rows.len);
}

test "worker snapshots when one session matches fit a small allocation budget" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    for (1..129) |id| try stats.connect(id, "worker", "Miner/1.0", "00000001", 32);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var checker: LockCheckingAllocator = .{ .backing = arena.allocator(), .mutex = &stats.mutex, .max_allocation_bytes = 8192 };
    rt.alloc = checker.allocator();
    defer rt.alloc = std.testing.allocator;
    const rows = try stats.clientWorkers(arena.allocator(), "worker", 64);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("Miner/1.0", rows[0].userAgent);
    try std.testing.expectEqual(@as(usize, 0), checker.locked_calls);
}

test "block snapshots when records grow between locks include the new records" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    stats.block(@splat(1), 1, .{}, "queued", false);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var checker: LockCheckingAllocator = .{ .backing = arena.allocator(), .mutex = &stats.mutex, .grow = .{ .stats = &stats, .operation = .blocks } };
    rt.alloc = checker.allocator();
    defer rt.alloc = std.testing.allocator;
    const rows = try stats.blocks(checker.allocator());
    try std.testing.expectEqual(@as(usize, 33), rows.len);
    try std.testing.expectEqual(@as(u32, 33), rows[0].height);
    try std.testing.expectEqual(@as(u32, 1), rows[32].height);
    try std.testing.expectEqual(@as(usize, 0), checker.locked_calls);
}

test "metrics persistence when lists grow between locks saves a consistent snapshot" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    stats.block(@splat(1), 1, .{}, "queued", false);
    stats.sample();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(std.testing.allocator, &.{ ".zig-cache", "tmp", &tmp.sub_path, "growing-stats.json" });
    defer std.testing.allocator.free(path);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var checker: LockCheckingAllocator = .{ .backing = arena.allocator(), .mutex = &stats.mutex, .grow = .{ .stats = &stats, .operation = .blocks }, .grow_points = true };
    rt.alloc = checker.allocator();
    defer rt.alloc = std.testing.allocator;
    try stats.save(path);
    const bytes = try rt.readFile(arena.allocator(), path, 1024 * 1024);
    var saved = try rt.parse(arena.allocator(), bytes);
    defer saved.deinit();
    try std.testing.expectEqual(@as(usize, 33), rt.get(saved.value, "blocks").array.items.len);
    try std.testing.expectEqual(@as(usize, 33), rt.get(saved.value, "chart").array.items.len);
    try std.testing.expectEqual(@as(i64, 33), rt.get(rt.get(saved.value, "totals"), "blocks_found").integer);
    try std.testing.expectEqual(@as(usize, 0), checker.locked_calls);
}

fn exerciseSnapshotAllocationFailures(a: std.mem.Allocator, operation: SnapshotOperation) !void {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    for (1..3) |id| {
        try stats.connect(id, "worker", "Miner/1.0", "00000001", 32);
        stats.share(id, 32, 64, @splat(@intCast(id)), false, 100);
        stats.block(@splat(@intCast(id)), @intCast(id), .{ .agent = metrics.Label.init("Miner/1.0"), .ex1 = metrics.Label.init("00000001") }, "queued", false);
    }
    stats.sample();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(std.testing.allocator, &.{ ".zig-cache", "tmp", &tmp.sub_path, "allocation-failure-stats.json" });
    defer std.testing.allocator.free(path);
    rt.alloc = a;
    defer rt.alloc = std.testing.allocator;
    // Every return, including OutOfMemory, must leave the share mutex available.
    defer {
        std.debug.assert(stats.mutex.inner.tryLock());
        stats.mutex.unlock();
    }
    switch (operation) {
        .workers => {
            const rows = try stats.workers(a, false);
            defer a.free(rows);
            for (rows) |row| {
                a.free(row.userAgent);
                a.free(row.extranonce1);
            }
        },
        .shares => {
            const rows = try stats.shares(a);
            defer a.free(rows);
            for (rows) |row| {
                a.free(row.userAgent);
                a.free(row.extranonce1);
                a.free(row.hash);
            }
        },
        .blocks => {
            const rows = try stats.blocks(a);
            defer a.free(rows);
            for (rows) |row| {
                a.free(row.hash);
                a.free(row.userAgent);
                a.free(row.extranonce1);
                a.free(row.result);
            }
        },
        .worker_chart => a.free(try stats.workerChart(a, "worker", null)),
        .save => try stats.save(path),
    }
}

test "metric snapshots when allocations fail release temporary memory and unlock" {
    for (std.enums.values(SnapshotOperation)) |operation| {
        try std.testing.checkAllAllocationFailures(std.testing.allocator, exerciseSnapshotAllocationFailures, .{operation});
    }
}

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

test "metric labels when truncated keep complete UTF-8 characters at the storage boundary" {
    const prefix: [255]u8 = @splat('a');
    const full = prefix[0..253] ++ "矿";
    try std.testing.expectEqualStrings(full, metrics.Label.init(full ++ "工").text());
    try std.testing.expectEqualStrings(&prefix, metrics.Label.init(&prefix ++ "矿").text());
}

test "legacy metrics when a label exceeds its buffer reject the snapshot before applying totals" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "long-label.json" });
    defer rt.alloc.free(path);
    const blocks = [_]metrics.Block{.{ .hash = @splat(9), .height = 1, .time = 1, .result = .{ .len = 257 } }};
    const bytes = try rt.json(rt.alloc, .{ .version = 1, .totals = metrics.Totals{ .blocks_found = 1 }, .workers = [_]u64{}, .blocks = &blocks, .chart = [_]u64{} });
    defer rt.alloc.free(bytes);
    try rt.atomicFile(path, bytes);
    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try std.testing.expectError(error.InvalidStatsSnapshot, restored.load(path));
    try std.testing.expectEqual(@as(u64, 0), restored.stats().totals.blocks_found);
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

test "overdue block checks never starve an unchecked older block during slow RPCs" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    const Rpc = struct {
        pub fn blockConfirmations(_: *@This(), _: [32]u8) !i64 {
            return 1;
        }
    };
    var rpc: Rpc = .{};
    for (0..17) |i| stats.block(@splat(@intCast(i)), 100, .{}, "accepted", true);
    for (0..17) |_| {
        stats.refreshBlockStatus(&rpc);
        // Every previous check is already due again by the next tick.
        for (stats.blocks_list.items) |*b| {
            if (b.next_check_ms != 0) b.next_check_ms = rt.mono() - 1;
        }
    }
    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    for (try stats.blocks(arena.allocator())) |b| try std.testing.expectEqual(.active_chain, b.chain_status);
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

test "accepted block when replayed after a restart retains its first confirmation and counts once" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "replay.json" });
    defer rt.alloc.free(path);
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    const hash = @as([32]u8, @splat(1));
    stats.block(hash, 1, .{ .agent = metrics.Label.init("Original") }, "accepted", true);
    try stats.save(path);

    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try restored.load(path);
    restored.block(hash, 1, .{ .agent = metrics.Label.init("Replay") }, "queued", false);
    restored.block(hash, 1, .{}, "inconclusive", false);
    try restored.save(path);
    var retried = metrics.Metrics.init();
    defer retried.deinit();
    try retried.load(path);
    retried.block(hash, 1, .{}, "accepted", true);
    try std.testing.expectEqual(@as(u64, 1), retried.stats().totals.blocks_accepted);
    try std.testing.expectEqual(@as(u64, 1), retried.stats().totals.blocks_found);
    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const original = try rt.json(a, try stats.blocks(a));
    try std.testing.expectEqualStrings(original, try rt.json(a, try restored.blocks(a)));
    try std.testing.expectEqualStrings(original, try rt.json(a, try retried.blocks(a)));
}

test "metrics persistence when periodic and submission saves overlap produces a readable snapshot" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(rt.alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "concurrent.json" });
    defer rt.alloc.free(path);
    var stats = metrics.Metrics.init();
    defer stats.deinit();
    const Writer = struct {
        failure: ?anyerror = null,
        fn run(self: *@This(), m: *metrics.Metrics, file: []const u8) void {
            for (0..8) |_| m.save(file) catch |err| {
                self.failure = err;
                return;
            };
        }
    };
    var periodic: Writer = .{};
    var submitter: Writer = .{};
    const thread = try std.Thread.spawn(.{}, Writer.run, .{ &periodic, &stats, path });
    stats.block(@splat(1), 1, .{}, "accepted", true);
    submitter.run(&stats, path);
    thread.join();
    if (periodic.failure) |err| return err;
    if (submitter.failure) |err| return err;
    var restored = metrics.Metrics.init();
    defer restored.deinit();
    try restored.load(path);
    try std.testing.expectEqual(@as(u64, 1), restored.stats().totals.blocks_accepted);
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
