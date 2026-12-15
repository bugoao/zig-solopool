const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Config = @import("config.zig").Config;
const Rpc = @import("rpc.zig").Rpc;
const Engine = @import("engine.zig").Engine;
const metrics = @import("metrics.zig");

/// One reference belongs to the reactor, one to the candidate. Neither worker
/// ever dereferences a client, which may disconnect before either I/O completes.
pub const Receipt = struct {
    pub const Status = enum(u8) { pending, ready, failed };
    status: std.atomic.Value(Status) = .init(.pending),
    refs: std.atomic.Value(u8) = .init(2),
    context: *anyopaque,
    wake: *const fn (*anyopaque) void,

    fn resolve(r: *Receipt, status: Status) void {
        if (r.status.cmpxchgStrong(.pending, status, .acq_rel, .acquire) == null) r.wake(r.context);
    }
    pub fn release(r: *Receipt) void {
        if (r.refs.fetchSub(1, .acq_rel) == 1) rt.alloc.destroy(r);
    }
};

const Candidate = struct {
    bytes: []u8 = &.{},
    hash: btc.Hash,
    height: u32 = 0,
    identity: metrics.Identity = .{},
    attempts: u32 = 0,
    due: i64 = 0,
    tip_epoch: u64 = 0,
    receipt: ?*Receipt = null,
    first_write: std.Io.Event = .unset,
    durable: bool = false,
    retry_checkpoint_pending: bool = false,
    storage_error: bool = false,
    waiting_parent: ?btc.Hash = null,
    terminal: enum { none, accepted, archived } = .none,
};
// Legacy pending files may contain a username; never use it as public identity.
const Saved = struct { version: u32 = 1, block: []const u8, height: u32, worker: []const u8 = "", identity: metrics.Identity = .{}, attempts: u32 = 0, reason: ?[]const u8 = null };

const Outcome = union(enum) { accepted, retry: []const u8, rejected: []const u8 };
fn classify(result: std.json.Value) !Outcome {
    if (result == .null) return .accepted;
    if (result != .string) return error.InvalidSubmitResult;
    const text = result.string;
    if (std.mem.trim(u8, text, " \r\n\t").len == 0) return error.InvalidSubmitResult;
    if (std.mem.eql(u8, text, "duplicate")) return .accepted;
    for ([_][]const u8{ "inconclusive", "duplicate-inconclusive", "prev-blk-not-found" }) |reason| {
        if (std.mem.eql(u8, text, reason)) return .{ .retry = text };
    }
    return .{ .rejected = text };
}

pub const Submitter = struct {
    const Lane = enum { first, retry };
    pub const Status = struct {
        storage: bool,
        submission: struct { available: bool, pending: u32, capacity: u32, rejected: u64 },
    };

    config: *const Config,
    rpc: *Rpc,
    engine: *Engine,
    stats: *metrics.Metrics,
    stats_path: []const u8,
    mutex: rt.Mutex = .{},
    pending: rt.List(*Candidate),
    writes: rt.List(*Candidate),
    known: std.AutoHashMap(btc.Hash, void),
    first_ready: std.Io.Condition = .init,
    retry_ready: std.Io.Condition = .init,
    write_ready: std.Io.Condition = .init,
    closing: bool = false,
    first_workers: [2]?std.Thread = @splat(null),
    retry_worker: ?std.Thread = null,
    writer: ?std.Thread = null,
    pending_dir: []const u8,
    failed_dir: []const u8,
    storage_errors: usize = 0,
    capacity_rejections: u64 = 0,
    tip: ?btc.Hash = null,
    tip_epoch: u64 = 0,

    pub fn init(c: *const Config, rpc: *Rpc, engine: *Engine, stats: *metrics.Metrics, stats_path: []const u8) !Submitter {
        const pending = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "pending-blocks" });
        errdefer rt.alloc.free(pending);
        const failed = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "failed-blocks" });
        errdefer rt.alloc.free(failed);
        try rt.mkdir(pending);
        try rt.mkdir(failed);
        return .{ .config = c, .rpc = rpc, .engine = engine, .stats = stats, .stats_path = stats_path, .pending = rt.List(*Candidate).init(rt.alloc), .writes = rt.List(*Candidate).init(rt.alloc), .known = std.AutoHashMap(btc.Hash, void).init(rt.alloc), .pending_dir = pending, .failed_dir = failed };
    }
    pub fn deinit(s: *Submitter) void {
        for (s.pending.items) |c| s.destroy(c);
        s.pending.deinit();
        s.writes.deinit();
        s.known.deinit();
        rt.alloc.free(s.pending_dir);
        rt.alloc.free(s.failed_dir);
    }
    fn destroy(_: *Submitter, c: *Candidate) void {
        if (c.receipt) |r| r.release();
        rt.alloc.free(c.bytes);
        rt.alloc.destroy(c);
    }
    fn finish(s: *Submitter, c: *Candidate) void {
        s.mutex.lock();
        _ = s.known.remove(c.hash);
        s.mutex.unlock();
        s.destroy(c);
    }
    pub fn status(s: *Submitter) Status {
        s.mutex.lock();
        defer s.mutex.unlock();
        const pending = s.known.count();
        const capacity = s.config.runtime.max_pending_blocks;
        return .{ .storage = s.storage_errors == 0, .submission = .{
            .available = pending < capacity and !s.closing and !rt.stopping.load(.acquire),
            .pending = pending,
            .capacity = capacity,
            .rejected = s.capacity_rejections,
        } };
    }
    /// Takes ownership of bytes on success. Reserve retry space even for
    /// candidates currently inside submitblock, so requeue never allocates.
    pub fn enqueue(s: *Submitter, bytes: []u8, height: u32, identity: metrics.Identity, context: *anyopaque, wake: *const fn (*anyopaque) void) !*Receipt {
        if (bytes.len < 81 or bytes.len > 4000000) return error.InvalidCandidate;
        const hash = btc.hash(bytes[0..80]);
        s.mutex.lock();
        defer s.mutex.unlock();
        if (s.known.contains(hash)) return error.DuplicateCandidate;
        if (s.closing or rt.stopping.load(.acquire)) return error.SubmitQueueFull;
        if (s.known.count() >= s.config.runtime.max_pending_blocks) {
            s.capacity_rejections +|= 1;
            return error.SubmitQueueFull;
        }
        const c = try rt.alloc.create(Candidate);
        errdefer rt.alloc.destroy(c);
        const receipt = try rt.alloc.create(Receipt);
        errdefer rt.alloc.destroy(receipt);
        receipt.* = .{ .context = context, .wake = wake };
        c.* = .{ .bytes = bytes, .hash = hash, .height = height, .identity = identity, .receipt = receipt };
        try s.pending.ensureTotalCapacity(@as(usize, s.known.count()) + 1);
        try s.writes.ensureUnusedCapacity(1);
        try s.known.put(hash, {});
        s.stats.block(hash, height, identity, "queued", false);
        s.pending.appendAssumeCapacity(c);
        s.writes.appendAssumeCapacity(c);
        s.first_ready.signal(rt.io);
        s.write_ready.signal(rt.io);
        rt.log("block found", .{ .height = height, .bytes = bytes.len });
        return receipt;
    }
    fn filename(s: *Submitter, c: *const Candidate, failed: bool) ![]u8 {
        const hash = try btc.display(rt.alloc, c.hash);
        defer rt.alloc.free(hash);
        return std.fmt.allocPrint(rt.alloc, "{s}/{s}.json", .{ if (failed) s.failed_dir else s.pending_dir, hash });
    }
    fn persist(s: *Submitter, c: *const Candidate, reason: ?[]const u8) !void {
        const path = try s.filename(c, reason != null);
        defer rt.alloc.free(path);
        const hex = try btc.hex(rt.alloc, c.bytes);
        defer rt.alloc.free(hex);
        const bytes = try rt.json(rt.alloc, Saved{ .block = hex, .height = c.height, .identity = c.identity, .attempts = c.attempts, .reason = reason });
        defer rt.alloc.free(bytes);
        try rt.durableFile(path, bytes);
    }
    fn removePending(s: *Submitter, c: *Candidate) !void {
        const path = try s.filename(c, false);
        defer rt.alloc.free(path);
        const tmp = try std.fmt.allocPrint(rt.alloc, "{s}.tmp", .{path});
        defer rt.alloc.free(tmp);
        for ([_][]const u8{ tmp, path }) |name| {
            std.Io.Dir.cwd().deleteFile(rt.io, name) catch |err| if (err != error.FileNotFound) return err;
        }
    }
    fn storage(s: *Submitter, c: *Candidate, failed: bool) void {
        s.mutex.lock();
        defer s.mutex.unlock();
        if (c.storage_error == failed) return;
        c.storage_error = failed;
        if (failed) s.storage_errors += 1 else s.storage_errors -= 1;
    }
    fn storageFailed(s: *Submitter, c: *Candidate, err: anyerror) void {
        s.storage(c, true);
        rt.errorLog("block storage failed", .{ .height = c.height, .reason = @errorName(err) });
    }
    fn writeLoop(s: *Submitter) void {
        while (true) {
            s.mutex.lock();
            while (s.writes.items.len == 0 and !s.closing) s.write_ready.waitUncancelable(rt.io, &s.mutex.inner);
            const next = if (s.writes.items.len != 0) s.writes.orderedRemove(0) else null;
            s.mutex.unlock();
            const c = next orelse return;
            // The submit worker may read immutable block bytes concurrently.
            // It waits for this event before updating attempts or removing files.
            defer c.first_write.set(rt.io);
            s.persist(c, null) catch |err| {
                s.storageFailed(c, err);
                continue;
            };
            c.durable = true;
            c.receipt.?.resolve(.ready);
        }
    }
    // Index only names at startup. A reduced queue limit must not prevent
    // draining an older backlog, nor load every full block into memory.
    fn recover(s: *Submitter) !void {
        var dir = try std.Io.Dir.cwd().openDir(rt.io, s.pending_dir, .{ .iterate = true });
        defer dir.close(rt.io);
        var it = dir.iterate();
        s.mutex.lock();
        defer s.mutex.unlock();
        while (try it.next(rt.io)) |entry| {
            if (entry.kind != .file) continue;
            const suffix: []const u8 = if (std.mem.endsWith(u8, entry.name, ".json.tmp")) ".json.tmp" else if (std.mem.endsWith(u8, entry.name, ".json")) ".json" else continue;
            const name = entry.name[0 .. entry.name.len - suffix.len];
            if (std.mem.indexOfAny(u8, name, "ABCDEF") != null) {
                rt.errorLog("pending block filename not canonical", .{ .file = entry.name });
                continue;
            }
            const hash = btc.hashFromDisplay(name) catch {
                rt.errorLog("pending block filename invalid", .{ .file = entry.name });
                continue;
            };
            if (s.known.contains(hash)) continue;
            const c = try rt.alloc.create(Candidate);
            errdefer rt.alloc.destroy(c);
            c.* = .{ .hash = hash, .durable = true };
            try s.known.put(hash, {});
            try s.pending.append(c);
        }
    }
    fn loadCandidate(s: *Submitter, c: *Candidate) !void {
        const path = try s.filename(c, false);
        defer rt.alloc.free(path);
        readCandidate(c, path) catch |err| {
            if (err != error.FileNotFound and err != error.InvalidCandidate) return err;
            const tmp = try std.fmt.allocPrint(rt.alloc, "{s}.tmp", .{path});
            defer rt.alloc.free(tmp);
            readCandidate(c, tmp) catch |tmp_err| return if (tmp_err == error.FileNotFound) err else tmp_err;
            // Never truncate an only-good temporary file on the next retry.
            std.Io.Dir.rename(.cwd(), tmp, .cwd(), path, rt.io) catch |rename_err| {
                rt.alloc.free(c.bytes);
                c.bytes = &.{};
                return rename_err;
            };
        };
        s.stats.block(c.hash, c.height, c.identity, "queued", false);
    }
    fn readCandidate(c: *Candidate, path: []const u8) !void {
        const bytes = rt.readFile(rt.alloc, path, 9 * 1024 * 1024) catch |err| return if (err == error.StreamTooLong) error.InvalidCandidate else err;
        defer rt.alloc.free(bytes);
        var parsed = std.json.parseFromSlice(Saved, rt.alloc, bytes, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCandidate;
        defer parsed.deinit();
        const saved = parsed.value;
        if (saved.version != 1 or saved.block.len < 162 or saved.block.len > 8000000 or
            !saved.identity.agent.valid() or !saved.identity.ex1.valid()) return error.InvalidCandidate;
        const block = btc.decode(rt.alloc, saved.block) catch |err| return if (err == error.OutOfMemory) err else error.InvalidCandidate;
        errdefer rt.alloc.free(block);
        if (!std.mem.eql(u8, &btc.hash(block[0..80]), &c.hash)) return error.InvalidCandidate;
        c.bytes = block;
        c.height = saved.height;
        c.identity = saved.identity;
        c.attempts = @max(c.attempts, saved.attempts);
    }
    pub fn start(s: *Submitter) !void {
        try s.recover();
        s.writer = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, writeLoop, .{s});
        errdefer s.join();
        for (&s.first_workers) |*worker| worker.* = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, run, .{ s, .first });
        s.retry_worker = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, run, .{ s, .retry });
        rt.log("block submit queue ready", .{ .mode = "parallel_submit_and_persist", .pending_dir = s.pending_dir, .failed_dir = s.failed_dir });
    }
    pub fn join(s: *Submitter) void {
        s.mutex.lock();
        s.closing = true;
        s.first_ready.broadcast(rt.io);
        s.retry_ready.signal(rt.io);
        s.write_ready.signal(rt.io);
        s.mutex.unlock();
        if (s.writer) |t| t.join();
        for (&s.first_workers) |*worker| {
            if (worker.*) |t| t.join();
            worker.* = null;
        }
        if (s.retry_worker) |t| t.join();
        s.writer = null;
        s.retry_worker = null;
        for (s.pending.items) |c| {
            if (!c.durable and c.terminal == .none) s.persist(c, null) catch |err| s.storageFailed(c, err);
        }
    }
    pub fn tipChanged(context: *anyopaque, tip: btc.Hash) void {
        const s: *Submitter = @ptrCast(@alignCast(context));
        s.mutex.lock();
        defer s.mutex.unlock();
        s.tip = tip;
        s.tip_epoch +%= 1;
        for (s.pending.items) |c| {
            if (c.waiting_parent) |parent| {
                if (std.mem.eql(u8, &parent, &tip)) c.due = 0;
            }
        }
        s.retry_ready.signal(rt.io);
    }
    fn nextCandidate(s: *Submitter, lane: Lane) ?*Candidate {
        const ready = if (lane == .first) &s.first_ready else &s.retry_ready;
        s.mutex.lock();
        defer s.mutex.unlock();
        while (!s.closing and !rt.stopping.load(.acquire)) {
            const now = rt.mono();
            var deadline: ?i64 = null;
            for (s.pending.items, 0..) |c, i| {
                // Only live first attempts own a receipt. Recovered files and
                // requeues have none, even when their saved attempts is zero.
                if ((c.receipt != null) != (lane == .first)) continue;
                if (c.due <= now) {
                    _ = s.pending.orderedRemove(i);
                    c.tip_epoch = s.tip_epoch;
                    return c;
                }
                deadline = @min(deadline orelse c.due, c.due);
            }
            if (deadline) |due| {
                ready.waitTimeout(rt.io, &s.mutex.inner, rt.timeout(due - now)) catch {};
            } else ready.waitUncancelable(rt.io, &s.mutex.inner);
        }
        return null;
    }
    fn retry(s: *Submitter, c: *Candidate) void {
        s.mutex.lock();
        defer s.mutex.unlock();
        c.due = rt.mono() + if (c.attempts > 0 and c.attempts < 4) @as(i64, 200) * c.attempts else 10000;
        // The new parent may have arrived while submitblock was in flight.
        if (c.waiting_parent) |parent| {
            if (s.tip) |tip| {
                if (s.tip_epoch != c.tip_epoch and std.mem.eql(u8, &parent, &tip)) c.due = 0;
            }
        }
        if (s.known.count() > s.config.runtime.max_pending_blocks and c.durable) {
            rt.alloc.free(c.bytes);
            c.bytes = &.{};
        }
        s.pending.appendAssumeCapacity(c);
        s.retry_ready.signal(rt.io);
    }
    fn attempt(s: *Submitter, c: *Candidate) !void {
        // First submit and file sync overlap. Never race a pending-file cleanup
        // or an attempts update against that initial write.
        var parsed = s.rpc.submitBlock(c.bytes) catch |err| {
            finishWrite(c);
            return err;
        };
        defer parsed.deinit();
        // Rpc.validateResponse has checked that the result field is present.
        const outcome = classify(parsed.value.object.get("result").?) catch |err| {
            finishWrite(c);
            return err;
        };
        if (outcome == .accepted) {
            if (c.receipt) |r| r.resolve(.ready);
            s.engine.requestRefresh();
        }
        finishWrite(c);
        switch (outcome) {
            .accepted => {
                c.terminal = .accepted;
                s.stats.block(c.hash, c.height, c.identity, "accepted", true);
                rt.log("block accepted", .{ .height = c.height });
            },
            .retry => |reason| {
                s.stats.block(c.hash, c.height, c.identity, reason, false);
                if (std.mem.eql(u8, reason, "prev-blk-not-found") or std.mem.eql(u8, reason, "inconclusive")) c.waiting_parent = c.bytes[4..36].*;
                if (c.attempts == 1) c.retry_checkpoint_pending = true;
            },
            .rejected => |reason| {
                c.retry_checkpoint_pending = false;
                s.stats.block(c.hash, c.height, c.identity, reason, false);
                s.persist(c, reason) catch |err| return s.storageFailed(c, err);
                c.terminal = .archived;
                rt.warn("block rejected", .{ .height = c.height, .reason = reason });
            },
        }
    }
    fn finishWrite(c: *Candidate) void {
        if (c.receipt != null) c.first_write.waitUncancelable(rt.io);
        c.attempts +|= 1;
    }
    fn complete(s: *Submitter, c: *Candidate) !void {
        // Failure here retries only the local commit, never an accepted RPC.
        if (c.terminal == .accepted) try s.stats.save(s.stats_path);
        try s.removePending(c);
        s.storage(c, false);
        s.finish(c);
    }
    fn run(s: *Submitter, lane: Lane) void {
        while (s.nextCandidate(lane)) |c| {
            if (c.terminal == .none) {
                if (c.bytes.len == 0) {
                    s.loadCandidate(c) catch |err| {
                        if (err == error.InvalidCandidate or err == error.FileNotFound) {
                            var display = c.hash;
                            std.mem.reverse(u8, &display);
                            rt.errorLog("pending block recovery invalid", .{ .hash = rt.fmt("{x}", .{&display}), .reason = @errorName(err) });
                            s.storage(c, false);
                            s.finish(c);
                            continue;
                        }
                        s.storageFailed(c, err);
                        s.retry(c);
                        continue;
                    };
                    if (!c.retry_checkpoint_pending) s.storage(c, false);
                }
                c.waiting_parent = null;
                s.attempt(c) catch |err| {
                    rt.warn("block submit retry", .{ .height = c.height, .attempt = c.attempts, .reason = @errorName(err) });
                };
                // A failed replacement leaves the original block durable but
                // its retry count stale. Retry the write before resolving any
                // outstanding receipt, even if this RPC failed.
                if (c.terminal == .none and (!c.durable or c.retry_checkpoint_pending)) {
                    if (s.persist(c, null)) |_| {
                        c.durable = true;
                        c.retry_checkpoint_pending = false;
                        s.storage(c, false);
                    } else |err| s.storageFailed(c, err);
                }
                if (c.receipt) |r| {
                    r.resolve(if (c.durable or c.terminal == .accepted) .ready else .failed);
                    r.release();
                    c.receipt = null;
                }
            }
            if (c.terminal != .none) {
                s.complete(c) catch |err| {
                    s.storageFailed(c, err);
                    s.retry(c);
                };
                continue;
            }
            s.retry(c);
        }
    }
};

test "completed block submissions release dedup hashes while retries retain them" {
    const previous_allocator = rt.alloc;
    rt.alloc = std.testing.allocator;
    defer rt.alloc = previous_allocator;

    var submitter = Submitter{
        .config = undefined,
        .rpc = undefined,
        .engine = undefined,
        .stats = undefined,
        .stats_path = undefined,
        .writes = rt.List(*Candidate).init(rt.alloc),
        .pending = rt.List(*Candidate).init(rt.alloc),
        .known = std.AutoHashMap(btc.Hash, void).init(rt.alloc),
        .pending_dir = undefined,
        .failed_dir = undefined,
    };
    defer submitter.pending.deinit();
    defer submitter.known.deinit();

    const bytes = try rt.alloc.alloc(u8, 81);
    @memset(bytes, 0);
    const hash = btc.hash(bytes[0..80]);
    const candidate = try rt.alloc.create(Candidate);
    candidate.* = .{ .bytes = bytes, .hash = hash, .height = 1, .identity = .{} };
    try submitter.known.put(hash, {});

    // A candidate remains deduplicated through in-flight work and retries.
    try std.testing.expect(submitter.known.contains(hash));
    // The terminal completion path destroys the candidate and releases its key.
    submitter.finish(candidate);
    try std.testing.expect(!submitter.known.contains(hash));
}

test "submitblock accepts explicit null and duplicate only and retries inconclusive results" {
    try std.testing.expect(try classify(.null) == .accepted);
    try std.testing.expect(try classify(.{ .string = "duplicate" }) == .accepted);
    for ([_][]const u8{ "inconclusive", "duplicate-inconclusive", "prev-blk-not-found" }) |reason| {
        try std.testing.expect(try classify(.{ .string = reason }) == .retry);
    }
    try std.testing.expect(try classify(.{ .string = "bad-cb-amount" }) == .rejected);
    try std.testing.expectError(error.InvalidSubmitResult, classify(.{ .bool = false }));
    try std.testing.expectError(error.InvalidSubmitResult, classify(.{ .integer = 0 }));
    try std.testing.expectError(error.InvalidSubmitResult, classify(.{ .string = " " }));
}
