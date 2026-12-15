const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
pub const Label = struct {
    data: [256]u8 = @splat(0),
    len: u16 = 0,
    pub fn init(value: []const u8) Label {
        var l: Label = .{};
        l.len = @intCast(@min(value.len, l.data.len));
        // Keep a complete UTF-8 prefix when the final code point crosses the limit.
        while (l.len > 0 and l.len < value.len and value[l.len] & 0xc0 == 0x80) l.len -= 1;
        @memcpy(l.data[0..l.len], value[0..l.len]);
        return l;
    }
    pub fn valid(l: *const Label) bool {
        return l.len <= l.data.len and std.unicode.utf8ValidateSlice(l.text());
    }
    pub fn text(l: *const Label) []const u8 {
        return l.data[0..l.len];
    }
};
pub const Bucket = struct { epoch: i64 = 0, work: f64 = 0 };
pub const BestShareBucket = struct { epoch: i64 = 0, difficulty: f64 = 0 };
pub const Worker = struct {
    id: u64,
    name: Label = .{},
    agent: Label = .{},
    ex1: Label = .{},
    active: bool = true,
    start_ms: i64 = 0,
    last_ms: i64 = 0,
    accepted: u64 = 0,
    rejected: u64 = 0,
    best: f64 = 0,
    diff: f64 = 0,
    buckets: [121]Bucket = @splat(.{}),
};
pub const Totals = struct { accepted: u64 = 0, rejected: u64 = 0, stale: u64 = 0, duplicates: u64 = 0, low_diff: u64 = 0, blocks_found: u64 = 0, blocks_accepted: u64 = 0, best_difficulty: f64 = 0, slow_disconnects: u64 = 0, validation_ns: u64 = 0, validation_samples: u64 = 0 };
pub const Identity = struct { agent: Label = .{}, ex1: Label = .{} };
const Share = struct { identity: Identity, hash: btc.Hash, difficulty: f64, assigned: f64, time: i64, block: bool };
// Keep the legacy worker field readable in version-1 snapshots, but never publish it.
pub const Block = struct { hash: btc.Hash, height: u32, worker: Label = .{}, identity: Identity = .{}, time: i64, result: Label, accepted: bool = false, confirmations: ?i64 = null, next_check_ms: i64 = 0 };
pub const Point = struct { time: i64, hashrate: f64, workers: usize };
pub const BestSharePoint = struct { time: i64, difficulty: f64 };
// Public miner identity is UA + en1 only; usernames can contain payout addresses.
pub const WorkerDto = struct { userAgent: []const u8, extranonce1: []const u8, active: bool, startTime: i64, lastSeen: i64, accepted: u64, rejected: u64, bestDifficulty: f64, difficulty: f64, hashRate: f64 };
const WorkerSnapshot = struct { agent: Label, ex1: Label, active: bool, start_ms: i64, last_ms: i64, accepted: u64, rejected: u64, best: f64, diff: f64, hashrate: f64 };
pub const ShareDto = struct { userAgent: []const u8, extranonce1: []const u8, hash: []const u8, difficulty: f64, assignedDifficulty: f64, timestampMs: i64, isBlock: bool };
pub const BlockDto = struct { hash: []const u8, height: u32, userAgent: []const u8, extranonce1: []const u8, timestampMs: i64, result: []const u8, accepted: bool, confirmations: ?i64, chain_status: enum { unknown, active_chain, orphaned } };
const LegacyWorker = struct { id: u64, name: []const u8, agent: []const u8, ex1: []const u8, start_ms: i64, last_ms: i64, accepted: u64, rejected: u64, best: f64, diff: f64 };
const LegacySaved = struct { version: u32, totals: Totals, workers: []const LegacyWorker, blocks: []const Block, chart: []const Point, best_share: [48]BestShareBucket = @splat(.{}), best_share_agent: []const u8 = "" };
const SavedBlock = struct { hash: []const u8, height: u32, userAgent: []const u8, extranonce1: []const u8, timestampMs: i64, result: []const u8, accepted: bool };
const Saved = struct { version: u32 = 2, totals: Totals, blocks: []const SavedBlock = &.{}, chart: []const Point, best_share: [48]BestShareBucket, best_share_agent: []const u8 };
const best_share_interval_ms: i64 = 30 * 60 * 1000;
const chart_retention_ms: i64 = 24 * 60 * 60 * 1000;
const max_chart_points: usize = 2880;
pub const Metrics = struct {
    mutex: rt.Mutex = .{},
    save_mutex: rt.Mutex = .{},
    workers_map: std.AutoHashMap(u64, Worker),
    total: Totals = .{},
    best_share_agent: Label = .{},
    buckets: [121]Bucket = @splat(.{}),
    best_share_buckets: [48]BestShareBucket = @splat(.{}),
    shares_ring: [128]Share = undefined,
    share_count: usize = 0,
    share_next: usize = 0,
    blocks_list: rt.List(Block),
    points: rt.List(Point),
    started: i64,
    pub fn init() Metrics {
        return .{ .workers_map = std.AutoHashMap(u64, Worker).init(rt.alloc), .blocks_list = rt.List(Block).init(rt.alloc), .points = rt.List(Point).init(rt.alloc), .started = rt.now() };
    }
    pub fn deinit(m: *Metrics) void {
        m.workers_map.deinit();
        m.blocks_list.deinit();
        m.points.deinit();
    }
    pub fn slowDisconnect(m: *Metrics) void {
        m.mutex.lock();
        defer m.mutex.unlock();
        m.total.slow_disconnects += 1;
    }
    pub fn connect(m: *Metrics, id: u64, name: []const u8, agent: []const u8, ex1: []const u8, diff: f64) !void {
        m.mutex.lock();
        defer m.mutex.unlock();
        // Evict disconnected history when possible; never reject an active worker.
        if (m.workers_map.count() >= 4096) {
            var it = m.workers_map.iterator();
            var oldest: ?u64 = null;
            var time: i64 = std.math.maxInt(i64);
            while (it.next()) |e| {
                if (!e.value_ptr.active and e.value_ptr.last_ms < time) {
                    oldest = e.key_ptr.*;
                    time = e.value_ptr.last_ms;
                }
            }
            if (oldest) |key| {
                _ = m.workers_map.remove(key);
            }
        }
        try m.workers_map.put(id, .{ .id = id, .name = Label.init(name), .agent = Label.init(agent), .ex1 = Label.init(ex1), .diff = diff, .start_ms = rt.now(), .last_ms = rt.now() });
    }
    pub fn disconnect(m: *Metrics, id: u64) struct { shares: u64, best_diff: f64 } {
        m.mutex.lock();
        defer m.mutex.unlock();
        if (m.workers_map.getPtr(id)) |w| {
            w.active = false;
            w.last_ms = rt.now();
            return .{ .shares = w.accepted, .best_diff = w.best };
        }
        return .{ .shares = 0, .best_diff = 0 };
    }
    pub fn setDiff(m: *Metrics, id: u64, diff: f64) void {
        m.mutex.lock();
        defer m.mutex.unlock();
        if (m.workers_map.getPtr(id)) |w| w.diff = diff;
    }
    fn add(buckets: *[121]Bucket, time: i64, work: f64) void {
        const epoch = @divFloor(time, 5000);
        const b = &buckets[@intCast(@mod(epoch, 121))];
        if (b.epoch != epoch) b.* = .{ .epoch = epoch };
        b.work += work;
    }
    fn rate(buckets: *const [121]Bucket, time: i64, started: i64) f64 {
        var work: f64 = 0;
        const epoch = @divFloor(time, 5000);
        for (buckets) |b| {
            if (b.epoch > epoch - 120 and b.epoch <= epoch) work += b.work;
        }
        return work * 4294967296.0 / @as(f64, @floatFromInt(std.math.clamp(time - started, 15000, 600000))) * 1000;
    }
    fn recordBestShare(buckets: *[48]BestShareBucket, time: i64, difficulty: f64) void {
        const epoch = @divFloor(time, best_share_interval_ms);
        const bucket = &buckets[@intCast(@mod(epoch, 48))];
        if (bucket.epoch != epoch) bucket.* = .{ .epoch = epoch };
        bucket.difficulty = @max(bucket.difficulty, difficulty);
    }
    pub fn share(m: *Metrics, id: u64, assigned: f64, actual: f64, hash: btc.Hash, is_block: bool, ns: u64) void {
        m.mutex.lock();
        defer m.mutex.unlock();
        const time = rt.now();
        recordBestShare(&m.best_share_buckets, time, actual);
        m.total.accepted += 1;
        if (actual > m.total.best_difficulty) {
            m.total.best_difficulty = actual;
            m.best_share_agent = if (m.workers_map.getPtr(id)) |w| w.agent else .{};
        }
        m.total.validation_ns +%= ns;
        m.total.validation_samples += 1;
        add(&m.buckets, time, assigned);
        var identity: Identity = .{};
        if (m.workers_map.getPtr(id)) |w| {
            w.accepted += 1;
            w.best = @max(w.best, actual);
            w.last_ms = time;
            add(&w.buckets, time, assigned);
            identity = .{ .agent = w.agent, .ex1 = w.ex1 };
        }
        m.shares_ring[m.share_next] = .{ .identity = identity, .hash = hash, .difficulty = actual, .assigned = assigned, .time = time, .block = is_block };
        m.share_next = (m.share_next + 1) % 128;
        m.share_count = @min(m.share_count + 1, 128);
    }
    pub fn reject(m: *Metrics, id: u64, code: u8) void {
        m.mutex.lock();
        defer m.mutex.unlock();
        m.total.rejected += 1;
        switch (code) {
            21 => m.total.stale += 1,
            22 => m.total.duplicates += 1,
            23 => m.total.low_diff += 1,
            else => {},
        }
        if (m.workers_map.getPtr(id)) |w| w.rejected += 1;
    }
    pub fn block(m: *Metrics, hash: btc.Hash, height: u32, identity: Identity, result: []const u8, accepted: bool) void {
        m.mutex.lock();
        defer m.mutex.unlock();
        for (m.blocks_list.items) |*b| {
            if (std.mem.eql(u8, &b.hash, &hash)) {
                // A pending file can outlive the confirmation snapshot. Replaying
                // it must not reopen the block or replace the original identity.
                if (b.accepted) return;
                if (accepted) m.total.blocks_accepted += 1;
                b.result = Label.init(result);
                b.accepted = accepted;
                b.time = rt.now();
                if (identity.agent.len > 0 or identity.ex1.len > 0) b.identity = identity;
                return;
            }
        }
        m.total.blocks_found += 1;
        if (accepted) m.total.blocks_accepted += 1;
        if (m.blocks_list.items.len >= 4096) _ = m.blocks_list.orderedRemove(0);
        m.blocks_list.append(.{ .hash = hash, .height = height, .identity = identity, .time = rt.now(), .result = Label.init(result), .accepted = accepted }) catch {};
    }
    pub fn stats(m: *Metrics) struct { totals: Totals, best_share_agent: Label, hashrate: f64, connections: usize, uptime: i64, validation_avg_ns: u64 } {
        m.mutex.lock();
        defer m.mutex.unlock();
        var count: usize = 0;
        var it = m.workers_map.valueIterator();
        while (it.next()) |w| {
            if (w.active) count += 1;
        }
        return .{ .totals = m.total, .best_share_agent = m.best_share_agent, .hashrate = rate(&m.buckets, rt.now(), m.started), .connections = count, .uptime = @divFloor(rt.now() - m.started, 1000), .validation_avg_ns = m.total.validation_ns / @max(1, m.total.validation_samples) };
    }
    pub fn workers(m: *Metrics, a: std.mem.Allocator, active_only: bool) ![]WorkerDto {
        return m.filteredWorkers(a, active_only, null, null);
    }
    pub fn clientWorkers(m: *Metrics, a: std.mem.Allocator, name: []const u8, session: ?u64) ![]WorkerDto {
        return m.filteredWorkers(a, false, name, session);
    }
    fn matchesWorker(w: *const Worker, active_only: bool, name: ?[]const u8, session: ?u64) bool {
        return (!active_only or w.active) and (name == null or std.mem.eql(u8, w.name.text(), name.?)) and (session == null or w.id == session.?);
    }
    fn snapshotWorkers(m: *Metrics, active_only: bool, name: ?[]const u8, session: ?u64) !rt.List(WorkerSnapshot) {
        var snapshot = rt.List(WorkerSnapshot).init(rt.alloc);
        errdefer snapshot.deinit();
        while (true) {
            m.mutex.lock();
            var count: usize = 0;
            var it = m.workers_map.valueIterator();
            while (it.next()) |w| {
                if (matchesWorker(w, active_only, name, session)) count += 1;
            }
            if (snapshot.capacity < count) {
                m.mutex.unlock();
                try snapshot.ensureTotalCapacityPrecise(count);
                continue;
            }
            const now = rt.now();
            it = m.workers_map.valueIterator();
            while (it.next()) |w| {
                if (!matchesWorker(w, active_only, name, session)) continue;
                snapshot.appendAssumeCapacity(.{ .agent = w.agent, .ex1 = w.ex1, .active = w.active, .start_ms = w.start_ms, .last_ms = w.last_ms, .accepted = w.accepted, .rejected = w.rejected, .best = w.best, .diff = w.diff, .hashrate = if (w.active) rate(&w.buckets, now, w.start_ms) else 0 });
            }
            m.mutex.unlock();
            return snapshot;
        }
    }
    fn filteredWorkers(m: *Metrics, a: std.mem.Allocator, active_only: bool, name: ?[]const u8, session: ?u64) ![]WorkerDto {
        var snapshot = try m.snapshotWorkers(active_only, name, session);
        defer snapshot.deinit();
        const out = try a.alloc(WorkerDto, snapshot.items.len);
        errdefer a.free(out);
        var initialized: usize = 0;
        errdefer for (out[0..initialized]) |row| {
            a.free(row.userAgent);
            a.free(row.extranonce1);
        };
        for (snapshot.items, out) |*w, *row| {
            const agent = try a.dupe(u8, w.agent.text());
            errdefer a.free(agent);
            const ex1 = try a.dupe(u8, w.ex1.text());
            row.* = .{ .userAgent = agent, .extranonce1 = ex1, .active = w.active, .startTime = w.start_ms, .lastSeen = w.last_ms, .accepted = w.accepted, .rejected = w.rejected, .bestDifficulty = w.best, .difficulty = w.diff, .hashRate = w.hashrate };
            initialized += 1;
        }
        return out;
    }
    pub fn shares(m: *Metrics, a: std.mem.Allocator) ![]ShareDto {
        var snapshot: [128]Share = undefined;
        m.mutex.lock();
        const count = m.share_count;
        for (snapshot[0..count], 0..) |*s, i| s.* = m.shares_ring[(m.share_next + 128 - 1 - i) % 128];
        m.mutex.unlock();
        const out = try a.alloc(ShareDto, count);
        errdefer a.free(out);
        var initialized: usize = 0;
        errdefer for (out[0..initialized]) |row| {
            a.free(row.userAgent);
            a.free(row.extranonce1);
            a.free(row.hash);
        };
        for (out, 0..) |*o, i| {
            const s = &snapshot[i];
            const agent = try a.dupe(u8, s.identity.agent.text());
            errdefer a.free(agent);
            const ex1 = try a.dupe(u8, s.identity.ex1.text());
            errdefer a.free(ex1);
            const hash = try btc.display(a, s.hash);
            o.* = .{ .userAgent = agent, .extranonce1 = ex1, .hash = hash, .difficulty = s.difficulty, .assignedDifficulty = s.assigned, .timestampMs = s.time, .isBlock = s.block };
            initialized += 1;
        }
        return out;
    }
    fn snapshotBlocks(m: *Metrics) !rt.List(Block) {
        var snapshot = rt.List(Block).init(rt.alloc);
        errdefer snapshot.deinit();
        while (true) {
            m.mutex.lock();
            const count = m.blocks_list.items.len;
            if (snapshot.capacity < count) {
                m.mutex.unlock();
                try snapshot.ensureTotalCapacity(count);
                continue;
            }
            snapshot.appendSliceAssumeCapacity(m.blocks_list.items);
            m.mutex.unlock();
            return snapshot;
        }
    }
    // Check one header per background tick. Earliest deadline wins, newest
    // record first on ties. Never hold the metrics lock across an RPC.
    pub fn refreshBlockStatus(m: *Metrics, rpc: anytype) void {
        const hash = blk: {
            m.mutex.lock();
            defer m.mutex.unlock();
            const now = rt.mono();
            var due: ?*Block = null;
            var i = m.blocks_list.items.len;
            while (i > 0) {
                i -= 1;
                const b = &m.blocks_list.items[i];
                if (!b.accepted or b.next_check_ms > now) continue;
                if (due == null or b.next_check_ms < due.?.next_check_ms) due = b;
                if (b.next_check_ms == 0) break;
            }
            break :blk (due orelse return).hash;
        };
        const confirmations = rpc.blockConfirmations(hash) catch |err| blk: {
            if (rt.stopping.load(.acquire)) return;
            rt.warn("block confirmation check failed", .{ .reason = @errorName(err) });
            break :blk null;
        };
        m.mutex.lock();
        defer m.mutex.unlock();
        for (m.blocks_list.items) |*b| {
            if (!b.accepted or !std.mem.eql(u8, &hash, &b.hash)) continue;
            b.confirmations = confirmations;
            b.next_check_ms = rt.mono() + 15_000;
            return;
        }
    }
    pub fn blocks(m: *Metrics, a: std.mem.Allocator) ![]BlockDto {
        var snapshot = try m.snapshotBlocks();
        defer snapshot.deinit();
        const out = try a.alloc(BlockDto, snapshot.items.len);
        errdefer a.free(out);
        var initialized: usize = 0;
        errdefer for (out[0..initialized]) |row| {
            a.free(row.hash);
            a.free(row.userAgent);
            a.free(row.extranonce1);
            a.free(row.result);
        };
        for (out, 0..) |*o, i| {
            const b = &snapshot.items[out.len - 1 - i];
            const hash = try btc.display(a, b.hash);
            errdefer a.free(hash);
            const agent = try a.dupe(u8, b.identity.agent.text());
            errdefer a.free(agent);
            const ex1 = try a.dupe(u8, b.identity.ex1.text());
            errdefer a.free(ex1);
            const result = try a.dupe(u8, b.result.text());
            o.* = .{ .hash = hash, .height = b.height, .userAgent = agent, .extranonce1 = ex1, .timestampMs = b.time, .result = result, .accepted = b.accepted, .confirmations = b.confirmations, .chain_status = if (b.confirmations) |n| (if (n == -1) .orphaned else .active_chain) else .unknown };
            initialized += 1;
        }
        return out;
    }
    pub fn sample(m: *Metrics) void {
        const s = m.stats();
        m.mutex.lock();
        defer m.mutex.unlock();
        const now = rt.now();
        m.pruneChartLocked(now);
        if (m.points.items.len >= max_chart_points) _ = m.points.orderedRemove(0);
        m.points.append(.{ .time = now, .hashrate = s.hashrate, .workers = s.connections }) catch {};
    }
    fn pruneChartLocked(m: *Metrics, now: i64) void {
        const oldest = now - chart_retention_ms;
        var retained: usize = 0;
        for (m.points.items) |point| if (point.time >= oldest and point.time <= now) {
            m.points.items[retained] = point;
            retained += 1;
        };
        m.points.shrinkRetainingCapacity(retained);
        while (m.points.items.len > max_chart_points) _ = m.points.orderedRemove(0);
    }
    pub fn chart(m: *Metrics, a: std.mem.Allocator) ![]Point {
        m.mutex.lock();
        defer m.mutex.unlock();
        return a.dupe(Point, m.points.items);
    }
    pub fn bestShareChart(m: *Metrics, a: std.mem.Allocator) ![]BestSharePoint {
        m.mutex.lock();
        defer m.mutex.unlock();
        const now = rt.now();
        const epoch = @divFloor(now, best_share_interval_ms);
        const out = try a.alloc(BestSharePoint, 48);
        for (out, 0..) |*point, index| {
            const tick = epoch - 47 + @as(i64, @intCast(index));
            const bucket = m.best_share_buckets[@intCast(@mod(tick, 48))];
            point.* = .{ .time = tick * best_share_interval_ms, .difficulty = if (bucket.epoch == tick) bucket.difficulty else 0 };
        }
        return out;
    }
    pub fn workerChart(m: *Metrics, a: std.mem.Allocator, name: []const u8, session: ?u64) ![]Point {
        const out = try a.alloc(Point, 120);
        var work: [120]f64 = @splat(0);
        var count: usize = 0;
        m.mutex.lock();
        const now = rt.now();
        const epoch = @divFloor(now, 5000);
        var it = m.workers_map.valueIterator();
        while (it.next()) |w| {
            if (!std.mem.eql(u8, w.name.text(), name) or (session != null and w.id != session.?)) continue;
            if (w.active) count += 1;
            for (&work, 0..) |*total_work, index| {
                const tick = epoch - 119 + @as(i64, @intCast(index));
                const b = w.buckets[@intCast(@mod(tick, 121))];
                if (b.epoch == tick) total_work.* += b.work;
            }
        }
        m.mutex.unlock();
        for (out, work, 0..) |*point, total_work, index| {
            const tick = epoch - 119 + @as(i64, @intCast(index));
            point.* = .{ .time = tick * 5000, .hashrate = total_work * 4294967296.0 / 5, .workers = count };
        }
        return out;
    }
    pub fn save(m: *Metrics, path: []const u8) !void {
        // Serialize snapshots through rename so an older periodic save cannot
        // overwrite a confirmation or race it for the same temporary file.
        m.save_mutex.lock();
        defer m.save_mutex.unlock();
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var blocks_snapshot = rt.List(Block).init(rt.alloc);
        defer blocks_snapshot.deinit();
        var points_snapshot = rt.List(Point).init(rt.alloc);
        defer points_snapshot.deinit();
        const state = while (true) {
            m.mutex.lock();
            const block_count = m.blocks_list.items.len;
            const point_count = m.points.items.len;
            if (blocks_snapshot.capacity < block_count or points_snapshot.capacity < point_count) {
                m.mutex.unlock();
                try blocks_snapshot.ensureTotalCapacity(block_count);
                try points_snapshot.ensureTotalCapacity(point_count);
                continue;
            }
            m.pruneChartLocked(rt.now());
            blocks_snapshot.appendSliceAssumeCapacity(m.blocks_list.items);
            points_snapshot.appendSliceAssumeCapacity(m.points.items);
            const snapshot_state = .{ .totals = m.total, .best_share = m.best_share_buckets, .best_share_agent = m.best_share_agent };
            m.mutex.unlock();
            break snapshot_state;
        };
        const blocks_out = try a.alloc(SavedBlock, blocks_snapshot.items.len);
        for (blocks_snapshot.items, blocks_out) |*entry, *saved_block| saved_block.* = .{ .hash = try btc.display(a, entry.hash), .height = entry.height, .userAgent = try a.dupe(u8, entry.identity.agent.text()), .extranonce1 = try a.dupe(u8, entry.identity.ex1.text()), .timestampMs = entry.time, .result = try a.dupe(u8, entry.result.text()), .accepted = entry.accepted };
        const saved: Saved = .{ .totals = state.totals, .blocks = blocks_out, .chart = points_snapshot.items, .best_share = state.best_share, .best_share_agent = state.best_share_agent.text() };
        const bytes = try rt.json(a, saved);
        try rt.durableFile(path, bytes);
    }
    pub fn load(m: *Metrics, path: []const u8) !void {
        const bytes = rt.readFile(rt.alloc, path, 32 * 1024 * 1024) catch |e| {
            if (e == error.FileNotFound) return;
            return e;
        };
        defer rt.alloc.free(bytes);
        const versioned = try std.json.parseFromSlice(struct { version: u32 }, rt.alloc, bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
        defer versioned.deinit();
        const now = rt.now();
        const oldest = now - chart_retention_ms;
        if (versioned.value.version == 1) {
            var legacy = try std.json.parseFromSlice(LegacySaved, rt.alloc, bytes, .{ .allocate = .alloc_always });
            defer legacy.deinit();
            if (legacy.value.blocks.len > 4096 or legacy.value.chart.len > max_chart_points) return error.InvalidStatsSnapshot;
            for (legacy.value.blocks) |*entry| {
                if (!entry.identity.agent.valid() or !entry.identity.ex1.valid() or !entry.result.valid()) return error.InvalidStatsSnapshot;
            }
            try m.blocks_list.ensureUnusedCapacity(legacy.value.blocks.len);
            try m.points.ensureUnusedCapacity(legacy.value.chart.len);
            m.total = legacy.value.totals;
            m.best_share_buckets = legacy.value.best_share;
            m.best_share_agent = Label.init(legacy.value.best_share_agent);
            for (legacy.value.blocks) |entry| {
                var restored = entry;
                restored.worker = .{};
                restored.confirmations = null;
                restored.next_check_ms = 0;
                m.blocks_list.appendAssumeCapacity(restored);
            }
            for (legacy.value.chart) |point| if (point.time >= oldest and point.time <= now) try m.points.append(point);
        } else if (versioned.value.version == 2) {
            var saved = try std.json.parseFromSlice(Saved, rt.alloc, bytes, .{ .allocate = .alloc_always });
            defer saved.deinit();
            if (saved.value.blocks.len > 4096 or saved.value.chart.len > max_chart_points) return error.InvalidStatsSnapshot;
            var blocks_in = rt.List(Block).init(rt.alloc);
            defer blocks_in.deinit();
            for (saved.value.blocks) |entry| {
                if (entry.userAgent.len > 256 or entry.extranonce1.len > 256 or entry.result.len > 256 or entry.timestampMs < 0) return error.InvalidStatsSnapshot;
                try blocks_in.append(.{ .hash = btc.hashFromDisplay(entry.hash) catch return error.InvalidStatsSnapshot, .height = entry.height, .identity = .{ .agent = Label.init(entry.userAgent), .ex1 = Label.init(entry.extranonce1) }, .time = entry.timestampMs, .result = Label.init(entry.result), .accepted = entry.accepted });
            }
            try m.blocks_list.ensureUnusedCapacity(blocks_in.items.len);
            try m.points.ensureUnusedCapacity(saved.value.chart.len);
            m.total = saved.value.totals;
            m.best_share_buckets = saved.value.best_share;
            m.best_share_agent = Label.init(saved.value.best_share_agent);
            m.blocks_list.appendSliceAssumeCapacity(blocks_in.items);
            for (saved.value.chart) |point| if (point.time >= oldest and point.time <= now) try m.points.append(point);
        } else return error.InvalidStatsSnapshot;
        m.pruneChartLocked(now);
    }
};

test "best share buckets keep the maximum per aligned half hour" {
    var buckets: [48]BestShareBucket = @splat(.{});
    const interval = best_share_interval_ms;
    Metrics.recordBestShare(&buckets, interval * 100, 10);
    Metrics.recordBestShare(&buckets, interval * 100 + 1, 25);
    Metrics.recordBestShare(&buckets, interval * 101, 7);

    try std.testing.expectEqual(@as(i64, 100), buckets[100 % 48].epoch);
    try std.testing.expectEqual(@as(f64, 25), buckets[100 % 48].difficulty);
    try std.testing.expectEqual(@as(i64, 101), buckets[101 % 48].epoch);
    try std.testing.expectEqual(@as(f64, 7), buckets[101 % 48].difficulty);

    Metrics.recordBestShare(&buckets, interval * 148, 3);
    try std.testing.expectEqual(@as(i64, 148), buckets[100 % 48].epoch);
    try std.testing.expectEqual(@as(f64, 3), buckets[100 % 48].difficulty);
}
