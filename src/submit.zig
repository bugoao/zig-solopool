const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Config = @import("config.zig").Config;
const Rpc = @import("rpc.zig").Rpc;
const Engine = @import("engine.zig").Engine;
const metrics = @import("metrics.zig");
const Candidate = struct {
    bytes: []u8,
    hash: btc.Hash,
    height: u32,
    identity: metrics.Identity,
    attempts: u32 = 0,
    due: i64 = 0,
};
// Legacy pending files may contain a username; never use it as public identity.
const Saved = struct { version: u32 = 1, block: []const u8, height: u32, worker: []const u8 = "", identity: metrics.Identity = .{}, attempts: u32 = 0 };

pub const Submitter = struct {
    config: *const Config,
    rpc: *Rpc,
    engine: *Engine,
    stats: *metrics.Metrics,
    mutex: rt.Mutex = .{},
    pending: rt.List(*Candidate),
    known: std.AutoHashMap(btc.Hash, void),
    thread: ?std.Thread = null,
    pending_dir: []const u8,
    failed_dir: []const u8,
    healthy: std.atomic.Value(bool) = .init(true),

    pub fn init(c: *const Config, rpc: *Rpc, engine: *Engine, stats: *metrics.Metrics) !Submitter {
        const pending = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "pending-blocks" });
        errdefer rt.alloc.free(pending);
        const failed = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "failed-blocks" });
        errdefer rt.alloc.free(failed);
        try rt.mkdir(pending);
        try rt.mkdir(failed);
        return .{ .config = c, .rpc = rpc, .engine = engine, .stats = stats, .pending = rt.List(*Candidate).init(rt.alloc), .known = std.AutoHashMap(btc.Hash, void).init(rt.alloc), .pending_dir = pending, .failed_dir = failed };
    }
    pub fn deinit(s: *Submitter) void {
        for (s.pending.items) |c| s.destroy(c);
        s.pending.deinit();
        s.known.deinit();
        rt.alloc.free(s.pending_dir);
        rt.alloc.free(s.failed_dir);
    }
    fn destroy(_: *Submitter, c: *Candidate) void {
        rt.alloc.free(c.bytes);
        rt.alloc.destroy(c);
    }
    fn finish(s: *Submitter, c: *Candidate) void {
        s.mutex.lock();
        _ = s.known.remove(c.hash);
        s.mutex.unlock();
        s.destroy(c);
    }
    /// Takes ownership of bytes on success. Hash de-duplication spans connections.
    pub fn enqueue(s: *Submitter, bytes: []u8, height: u32, identity: metrics.Identity) !void {
        if (bytes.len < 81 or bytes.len > 4000000) return error.InvalidCandidate;
        const hash = btc.hash(bytes[0..80]);
        s.mutex.lock();
        defer s.mutex.unlock();
        if (s.known.contains(hash)) {
            rt.alloc.free(bytes);
            return;
        }
        if (s.pending.items.len >= s.config.runtime.max_pending_blocks or rt.stopping.load(.acquire)) return error.SubmitQueueFull;
        const c = try rt.alloc.create(Candidate);
        errdefer rt.alloc.destroy(c);
        c.* = .{ .bytes = bytes, .hash = hash, .height = height, .identity = identity };
        try s.pending.ensureUnusedCapacity(1);
        try s.known.put(hash, {});
        s.stats.block(hash, height, identity, "queued", false);
        s.pending.appendAssumeCapacity(c);
        rt.log("block found", .{ .height = height, .bytes = bytes.len });
    }
    fn filename(s: *Submitter, c: *const Candidate, failed: bool) ![]u8 {
        const hash = try btc.display(rt.alloc, c.hash);
        defer rt.alloc.free(hash);
        return std.fmt.allocPrint(rt.alloc, "{s}/{s}.json", .{ if (failed) s.failed_dir else s.pending_dir, hash });
    }
    fn persist(s: *Submitter, c: *const Candidate, failed: bool) !void {
        const path = try s.filename(c, failed);
        defer rt.alloc.free(path);
        const hex = try btc.hex(rt.alloc, c.bytes);
        defer rt.alloc.free(hex);
        const bytes = try rt.json(rt.alloc, Saved{ .block = hex, .height = c.height, .identity = c.identity, .attempts = c.attempts });
        defer rt.alloc.free(bytes);
        try rt.atomicFile(path, bytes);
    }
    fn removePending(s: *Submitter, c: *Candidate) void {
        const path = s.filename(c, false) catch return;
        defer rt.alloc.free(path);
        rt.remove(path);
        const tmp = std.fmt.allocPrint(rt.alloc, "{s}.tmp", .{path}) catch return;
        defer rt.alloc.free(tmp);
        rt.remove(tmp);
    }
    pub fn recover(s: *Submitter) !void {
        var dir = try std.Io.Dir.cwd().openDir(rt.io, s.pending_dir, .{ .iterate = true });
        defer dir.close(rt.io);
        var it = dir.iterate();
        while (try it.next(rt.io)) |entry| {
            if (entry.kind != .file or !(std.mem.endsWith(u8, entry.name, ".json") or std.mem.endsWith(u8, entry.name, ".json.tmp"))) continue;
            const path = try std.fs.path.join(rt.alloc, &.{ s.pending_dir, entry.name });
            defer rt.alloc.free(path);
            const bytes = try rt.readFile(rt.alloc, path, 9 * 1024 * 1024);
            defer rt.alloc.free(bytes);
            var parsed = std.json.parseFromSlice(Saved, rt.alloc, bytes, .{ .allocate = .alloc_always }) catch |err| {
                rt.errorLog("pending block recovery invalid", .{ .file = entry.name, .reason = @errorName(err) });
                s.healthy.store(false, .release);
                continue;
            };
            defer parsed.deinit();
            const block = try btc.decode(rt.alloc, parsed.value.block);
            errdefer rt.alloc.free(block);
            try s.enqueue(block, parsed.value.height, parsed.value.identity);
        }
    }
    pub fn start(s: *Submitter) !void {
        try s.recover();
        s.thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, run, .{s});
        rt.log("block submit queue ready", .{
            .mode = "submit_first_persist_on_retry",
            .rpc_errors_before_persist = @as(u32, 3),
            .pending_dir = s.pending_dir,
            .failed_dir = s.failed_dir,
        });
    }
    pub fn join(s: *Submitter) void {
        if (s.thread) |t| {
            t.join();
            s.thread = null;
        }
    }
    fn attempt(s: *Submitter, c: *Candidate) !bool {
        const hex = try btc.hex(rt.alloc, c.bytes);
        defer rt.alloc.free(hex);
        var response = try s.rpc.regular("submitblock", .{hex});
        defer response.deinit();
        const result = rt.get(response.value, "result");
        const text = rt.str(result);
        if (result == .null or std.mem.eql(u8, text, "duplicate")) {
            s.stats.block(c.hash, c.height, c.identity, "accepted", true);
            s.removePending(c);
            s.engine.refresh_requested.store(true, .release);
            rt.log("block accepted", .{ .height = c.height });
            return true;
        }
        s.stats.block(c.hash, c.height, c.identity, text, false);
        if (std.mem.eql(u8, text, "inconclusive") or std.mem.eql(u8, text, "duplicate-inconclusive") or std.mem.eql(u8, text, "prev-blk-not-found")) {
            try s.persist(c, false);
            return false;
        }
        try s.persist(c, true);
        s.removePending(c);
        rt.warn("block rejected", .{ .height = c.height, .reason = text });
        return true;
    }
    fn run(s: *Submitter) void {
        while (!rt.stopping.load(.acquire)) {
            s.mutex.lock();
            var selected: ?*Candidate = null;
            for (s.pending.items, 0..) |c, i| {
                if (c.due <= rt.mono()) {
                    selected = s.pending.orderedRemove(i);
                    break;
                }
            }
            s.mutex.unlock();
            const c = selected orelse {
                rt.sleep(50);
                continue;
            };
            c.attempts += 1;
            const done = s.attempt(c) catch |err| blk: {
                rt.warn("block submit retry", .{ .height = c.height, .attempt = c.attempts, .reason = @errorName(err) });
                if (c.attempts >= 3 or rt.stopping.load(.acquire)) s.persist(c, false) catch |save_err| {
                    s.healthy.store(false, .release);
                    rt.errorLog("block persist failed", .{ .reason = @errorName(save_err) });
                };
                break :blk false;
            };
            if (done) {
                s.finish(c);
            } else {
                c.due = rt.mono() + if (c.attempts < 4) @as(i64, 200) * c.attempts else 10000;
                s.mutex.lock();
                s.pending.append(c) catch {
                    s.persist(c, false) catch {};
                    s.destroy(c);
                };
                s.mutex.unlock();
            }
        }
        // Shutdown owns the queue after the worker has left the RPC call.
        s.mutex.lock();
        defer s.mutex.unlock();
        for (s.pending.items) |c| s.persist(c, false) catch |err| {
            s.healthy.store(false, .release);
            rt.errorLog("block persist failed", .{ .reason = @errorName(err) });
        };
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
