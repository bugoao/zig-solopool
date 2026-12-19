const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Config = @import("config.zig").Config;
const Rpc = @import("rpc.zig").Rpc;
pub const Job = @import("job.zig").Job;
const WorkStatus = enum { expired, live, block_only };
const Entry = struct {
    job: *Job,
    expires: i64 = std.math.maxInt(i64),
    shares_until: i64 = std.math.maxInt(i64),
};
const PublishMode = enum { template, recovery, fast };
pub const FastHeaderResult = struct { hash: btc.Hash, published: bool };
const ZmqRefresh = struct { hash: ?btc.Hash, topics: u8 };
const LongpollRequest = struct { id: []const u8, failure_epoch: u64, gbt_generation: u64 };
const AppliedGbt = struct {
    prev: btc.Hash,
    fingerprint: btc.Hash,
    height: u32,
    submit_old: bool,
    from_longpoll: bool,

    fn matches(known: AppliedGbt, job: *const Job) bool {
        return known.height == job.height and known.submit_old == job.submit_old and
            std.mem.eql(u8, &known.fingerprint, &job.fingerprint);
    }
};
pub const Snapshot = struct { ready: bool, rpc: bool, height: u32, rewardSatoshis: u64, jobId: u64, source: []const u8, transactions: usize, transactionBytes: usize, retainedJobs: usize, retainedBytes: usize, networkDifficulty: f64, fast: bool, lastRefreshMs: i64, epoch: u64 };
const network_hashrate_interval_ms: i64 = 15_000;
pub const Engine = struct {
    config: *const Config,
    rpc: *Rpc,
    mutex: rt.Mutex = .{},
    refresh_mutex: rt.Mutex = .{},
    rpc_refresh_mutex: rt.Mutex = .{},
    entries: rt.List(Entry),
    current: ?*Job = null,
    verified: ?*Job = null,
    counter: std.atomic.Value(u64) = .init(0),
    epoch: u64 = 0,
    gbt_generation: u64 = 0,
    applied_gbt: ?AppliedGbt = null,
    failure_epoch: u64 = 0,
    online: bool = false,
    chain_tip_mismatch: bool = false,
    fast_parent_confirmed: bool = false,
    rejected_fast_parent: ?btc.Hash = null,
    failure_since: ?i64 = null,
    last_rpc_ok: i64 = 0,
    last_probe_epoch: ?u64 = null,
    last_refresh: i64 = 0,
    network_hashrate: ?f64 = null,
    stats: ?*@import("metrics.zig").Metrics = null,
    notify_context: ?*anyopaque = null,
    notify: ?*const fn (*anyopaque, *Job, bool) void = null,
    // Installed before start. Invoked with refresh_mutex held and mutex released.
    // A callback may lock its own queue but must not re-enter publication.
    tip_context: ?*anyopaque = null,
    tip_changed: ?*const fn (*anyopaque, btc.Hash) void = null,
    maintenance_wake: std.Io.Condition = .init,
    refresh_requested: bool = false,
    zmq_requested: ?ZmqRefresh = null,
    zmq_notifications: std.atomic.Value(u64) = .init(0),
    activity: @import("activity.zig").Feed = .{},
    longpoll: ?std.Thread = null,
    maintenance: ?std.Thread = null,
    network_hashrate_thread: ?std.Thread = null,
    rpc_health_thread: ?std.Thread = null,
    longpoll_id: []const u8 = "",
    pub fn init(c: *const Config, r: *Rpc) Engine {
        var e: Engine = .{ .config = c, .rpc = r, .entries = rt.List(Entry).init(rt.alloc) };
        rt.io.random(&e.activity.salt);
        return e;
    }
    pub fn deinit(e: *Engine) void {
        for (e.entries.items) |entry| entry.job.release();
        e.entries.deinit();
        if (e.verified) |v| v.release();
        if (e.longpoll_id.len > 0) rt.alloc.free(e.longpoll_id);
    }
    pub fn nextId(e: *Engine) u64 {
        return e.counter.fetchAdd(1, .monotonic) + 1;
    }
    pub fn requestRefresh(e: *Engine) void {
        e.mutex.lock();
        defer e.mutex.unlock();
        e.refresh_requested = true;
        e.maintenance_wake.signal(rt.io);
    }
    pub fn requestZmqRefresh(e: *Engine, hash: btc.Hash, rawblock: bool) void {
        _ = e.zmq_notifications.fetchAdd(1, .monotonic);
        const topic: u8 = if (rawblock) 2 else 1;
        e.mutex.lock();
        defer e.mutex.unlock();
        if (e.zmq_requested) |*pending| {
            pending.topics |= topic;
            // When distinct tips were announced, fetch Core's current tip.
            if (pending.hash) |prior| {
                if (!std.mem.eql(u8, &prior, &hash)) pending.hash = null;
            }
        } else {
            e.zmq_requested = .{ .hash = hash, .topics = topic };
        }
        e.maintenance_wake.signal(rt.io);
    }
    pub fn acquire(e: *Engine) ?*Job {
        e.mutex.lock();
        defer e.mutex.unlock();
        if (!e.availableLocked() or e.workPausedLocked()) return null;
        return if (e.current) |j| j.retain() else null;
    }
    fn availableLocked(e: *Engine) bool {
        return e.current != null and (e.online or (e.failure_since != null and rt.mono() - e.failure_since.? < e.config.bitcoind.failure_grace_ms));
    }
    fn workPausedLocked(e: *Engine) bool {
        return e.chain_tip_mismatch;
    }
    pub fn workPaused(e: *Engine) bool {
        e.mutex.lock();
        defer e.mutex.unlock();
        return e.workPausedLocked();
    }
    pub fn live(e: *Engine, id: u64) bool {
        return !e.workPaused() and e.workStatus(id) == .live;
    }
    pub fn rpcGraceExpired(e: *Engine) bool {
        e.mutex.lock();
        defer e.mutex.unlock();
        return !e.availableLocked();
    }
    pub fn workStatus(e: *Engine, id: u64) WorkStatus {
        e.mutex.lock();
        defer e.mutex.unlock();
        if (!e.availableLocked()) return .expired;
        const now = rt.mono();
        for (e.entries.items) |entry| {
            if (entry.job.id == id and entry.expires > now)
                return if (entry.shares_until > now) .live else .block_only;
        }
        return .expired;
    }
    pub fn snapshot(e: *Engine) Snapshot {
        e.mutex.lock();
        defer e.mutex.unlock();
        const j = e.current;
        return .{ .ready = e.online and !e.workPausedLocked() and j != null, .rpc = e.online, .height = if (j) |v| v.height else 0, .rewardSatoshis = if (j) |v| v.value else 0, .jobId = if (j) |v| v.id else 0, .source = if (j) |v| (if (v.fast) "p2p_fast" else "gbt") else "unavailable", .transactions = if (j) |v| v.txs.transaction_count else 0, .transactionBytes = if (j) |v| v.txs.raw.len else 0, .retainedJobs = e.entries.items.len, .retainedBytes = e.retainedBytesLocked(), .networkDifficulty = if (j) |v| @as(f64, @floatFromInt(btc.diff_one)) / @as(f64, @floatFromInt(v.target)) else 0, .fast = if (j) |v| v.fast else false, .lastRefreshMs = e.last_refresh, .epoch = e.epoch };
    }
    pub fn networkHashRate(e: *Engine) ?f64 {
        e.mutex.lock();
        defer e.mutex.unlock();
        return e.network_hashrate;
    }
    fn refreshNetworkHashRate(e: *Engine) void {
        var response = e.rpc.regular("getnetworkhashps", .{@as(u32, 24)}) catch |err| {
            rt.warn("network hashrate refresh failed", .{ .reason = @errorName(err) });
            return;
        };
        defer response.deinit();
        const value = rt.num(rt.get(response.value, "result"), -1);
        if (!std.math.isFinite(value) or value < 0) {
            rt.warn("network hashrate refresh failed", .{ .reason = "invalid_result" });
            return;
        }
        e.mutex.lock();
        e.network_hashrate = value;
        e.mutex.unlock();
    }
    fn networkHashRateLoop(e: *Engine) void {
        var next_sample = rt.mono();
        while (!rt.stopping.load(.acquire)) {
            if (rt.mono() >= next_sample) {
                e.refreshNetworkHashRate();
                next_sample = rt.mono() + network_hashrate_interval_ms;
            }
            if (e.stats) |stats| stats.refreshBlockStatus(e.rpc);
            rt.sleep(250);
        }
    }
    fn rpcHealthLoop(e: *Engine) void {
        const grace_ms = @as(i64, e.config.bitcoind.failure_grace_ms);
        const interval_ms = @max(100, @min(5000, if (grace_ms > 0) @divTrunc(grace_ms, 3) else 100));
        while (!rt.stopping.load(.acquire)) {
            rt.sleep(interval_ms);
            if (rt.stopping.load(.acquire)) break;

            e.mutex.lock();
            const generation = e.gbt_generation;
            const failure_epoch = e.failure_epoch;
            const has_work = e.current != null and e.verified != null;
            e.mutex.unlock();
            if (!has_work) continue;

            const timeout_ms = @max(100, @min(@as(i64, e.config.bitcoind.rpc_timeout_ms), interval_ms));
            var response = e.rpc.call("getbestblockhash", .{}, timeout_ms) catch |err| {
                if (!rt.stopping.load(.acquire)) e.healthProbeFailed(generation, err);
                continue;
            };
            defer response.deinit();
            const value = rt.get(response.value, "result");
            const parsed_tip = if (value == .string) btc.hashFromDisplay(value.string) catch null else null;
            const tip = parsed_tip orelse {
                e.healthProbeFailed(generation, error.InvalidRpcResponse);
                continue;
            };

            e.refresh_mutex.lock();
            e.mutex.lock();
            if (generation != e.gbt_generation) {
                e.mutex.unlock();
                e.refresh_mutex.unlock();
                continue;
            }
            const active = e.current;
            const authority = e.verified;
            const matches_active = active != null and std.mem.eql(u8, &tip, &active.?.prev);
            const fast = active != null and active.?.fast;
            if (fast and matches_active) {
                e.fast_parent_confirmed = true;
            }
            const matches = matches_active or (fast and !e.fast_parent_confirmed and
                authority != null and std.mem.eql(u8, &tip, &authority.?.prev));
            e.last_rpc_ok = rt.mono();
            if (failure_epoch == e.failure_epoch) e.last_probe_epoch = failure_epoch;
            if (e.online) e.chain_tip_mismatch = !matches;
            if (fast and !matches) {
                e.refresh_requested = true;
                e.maintenance_wake.signal(rt.io);
            }
            e.mutex.unlock();
            e.refresh_mutex.unlock();
        }
    }
    fn healthProbeFailed(e: *Engine, generation: u64, err: anyerror) void {
        e.refresh_mutex.lock();
        defer e.refresh_mutex.unlock();
        e.mutex.lock();
        defer e.mutex.unlock();
        if (!e.online or generation != e.gbt_generation) return;
        e.recordFailureLocked(err);
        e.refresh_requested = true;
        e.maintenance_wake.signal(rt.io);
        rt.warn("template refresh failed", .{ .source = "health_probe", .reason = @errorName(err) });
    }
    fn retainedBytesLocked(e: *Engine) usize {
        var total: usize = 0;
        for (e.entries.items, 0..) |entry, i| {
            var seen = false;
            for (e.entries.items[0..i]) |old| {
                if (old.job.txs == entry.job.txs) {
                    seen = true;
                    break;
                }
            }
            if (!seen) total += entry.job.txs.raw.len;
        }
        return total;
    }
    fn pruneLocked(e: *Engine) void {
        const now = rt.mono();
        var i: usize = 0;
        while (i < e.entries.items.len) {
            if (e.entries.items[i].job != e.current and e.entries.items[i].expires <= now) {
                const old = e.entries.orderedRemove(i);
                old.job.release();
            } else i += 1;
        }
        const max_count = @as(usize, e.config.runtime.keep_old_jobs) + e.config.runtime.max_retired_jobs + 1;
        // The active template cannot be evicted. Dropping empty fast work
        // cannot reduce the retained bytes below that mandatory allocation.
        const max_bytes = @max(e.config.runtime.max_retained_transaction_bytes, if (e.current) |j| j.txs.raw.len else 0);
        while (e.entries.items.len > max_count or (e.retainedBytesLocked() > max_bytes and e.entries.items.len > 1)) {
            const old = e.entries.orderedRemove(0);
            if (old.job == e.current) {
                e.entries.insert(0, old) catch {};
                break;
            }
            old.job.release();
        }
    }
    /// Caller holds refresh_mutex. Takes ownership of the longpoll ID on success,
    /// even when the candidate does not change active work.
    fn publish(e: *Engine, j: *Job, mode: PublishMode, longpoll_id: ?[]const u8) !bool {
        return e.publishWithCoreVerdict(j, mode, longpoll_id, null);
    }
    fn publishWithCoreVerdict(e: *Engine, j: *Job, mode: PublishMode, longpoll_id: ?[]const u8, invalid_parent: ?btc.Hash) !bool {
        e.mutex.lock();
        const rpc_grace_expired = !e.availableLocked();
        if (e.current) |old| {
            if ((mode == .template or mode == .fast) and old.fast == j.fast and old.submit_old == j.submit_old and
                std.mem.eql(u8, &old.fingerprint, &j.fingerprint))
            {
                if (longpoll_id) |id| e.recordGbtLocked(j, id, true);
                e.mutex.unlock();
                return false;
            }
            if (mode == .fast and old.fast) {
                e.mutex.unlock();
                return false;
            }
            if (mode != .fast and e.waitingOnFastParentLocked(j) and !rpc_grace_expired and
                (invalid_parent == null or !std.mem.eql(u8, &invalid_parent.?, &old.prev)))
            {
                if (longpoll_id) |id| e.recordGbtLocked(j, id, false);
                e.mutex.unlock();
                rt.debugLog("template_refresh_skipped", .{ .source = j.source, .reason = "awaiting_fast_parent" });
                return false;
            }
        }
        const new_block = if (e.current) |old| !std.mem.eql(u8, &old.prev, &j.prev) else true;
        const confirms_fast = if (e.current) |old| old.fast and !j.fast and !new_block and old.height == j.height else false;
        const clean = new_block or (mode == .recovery and rpc_grace_expired) or
            (!confirms_fast and (mode == .recovery or !j.submit_old));
        e.entries.ensureUnusedCapacity(1) catch |err| {
            e.mutex.unlock();
            return err;
        };
        j.bindId(e.nextId()) catch |err| {
            e.mutex.unlock();
            return err;
        };
        j.publication = e.epoch + 1;
        j.template_clean = clean;
        const now = rt.mono();
        const expires = if (j.fast)
            std.math.maxInt(i64)
        else if (j.submit_old)
            now + @as(i64, e.config.runtime.retired_job_max_age_secs) * 1000
        else
            now;
        for (e.entries.items) |*entry| {
            if (entry.job.fast) {
                // Core's submitold applies to a previous GBT, while fast work already mines this parent.
                if (!clean and entry.job.height == j.height and std.mem.eql(u8, &entry.job.prev, &j.prev)) continue;
                entry.shares_until = @min(entry.shares_until, now);
                entry.expires = @min(entry.expires, now + @as(i64, e.config.runtime.retired_job_max_age_secs) * 1000);
                continue;
            }
            entry.expires = @min(entry.expires, expires);
        }
        e.entries.appendAssumeCapacity(.{ .job = j.retain() });
        e.current = j;
        e.fast_parent_confirmed = false;
        e.epoch += 1;
        e.pruneLocked();
        const changed_tip = !j.fast and (e.verified == null or !std.mem.eql(u8, &e.verified.?.prev, &j.prev));
        if (!j.fast) {
            if (invalid_parent) |hash| e.rejected_fast_parent = hash;
            if (changed_tip and invalid_parent == null) e.rejected_fast_parent = null;
            if (e.verified) |old| old.release();
            e.verified = j.retain();
        }
        if (longpoll_id) |id| e.recordGbtLocked(j, id, true);
        const hook = e.notify;
        const context = e.notify_context;
        // Recompute retired-work expiry deadlines.
        e.maintenance_wake.signal(rt.io);
        e.mutex.unlock();
        if (changed_tip) {
            if (e.tip_changed) |f| f(e.tip_context.?, j.prev);
        }
        if (hook) |f| f(context.?, j, clean);
        var displayed = j.prev;
        std.mem.reverse(u8, &displayed);
        const fields = .{
            .source = j.source,
            .job_id = j.id_text,
            .height = j.height,
            .txs = j.txs.transaction_count,
            .reward = rt.fmt("{d} sat", .{j.value}),
            .nbits = rt.fmt("{x:0>8}", .{j.bits}),
            .clean_jobs = clean,
            .peer = if (j.peer.len > 0) j.peer else @as(?[]const u8, null),
            .hash = if (j.fast) rt.fmt("{x}", .{&displayed}) else null,
        };
        if (new_block) rt.log("new block", fields) else rt.log("template update", fields);
        return true;
    }
    fn recordGbtLocked(e: *Engine, j: *const Job, id: []const u8, applied: bool) void {
        const same_revision = if (e.applied_gbt) |known|
            e.online and std.mem.eql(u8, id, e.longpoll_id) and known.matches(j)
        else
            false;
        if (e.longpoll_id.len > 0) rt.alloc.free(e.longpoll_id);
        e.longpoll_id = id;
        e.online = true;
        e.chain_tip_mismatch = false;
        e.failure_since = null;
        e.last_rpc_ok = rt.mono();
        e.last_refresh = rt.now();
        // A valid response behind a fast job can advance the longpoll cursor,
        // but cannot serve as proof that its work is already active.
        if (!applied) {
            e.applied_gbt = null;
        } else if (!same_revision) {
            e.gbt_generation += 1;
            e.applied_gbt = .{
                .prev = j.prev,
                .fingerprint = j.fingerprint,
                .height = j.height,
                .submit_old = j.submit_old,
                .from_longpoll = std.mem.eql(u8, j.source, "longpoll"),
            };
        }
    }
    fn waitingOnFastParentLocked(e: *Engine, j: *const Job) bool {
        const current = e.current orelse return false;
        const verified = e.verified orelse return false;
        return current.fast and !e.fast_parent_confirmed and j.height == verified.height and
            std.mem.eql(u8, &j.prev, &verified.prev);
    }

    fn coreInvalidFastParent(e: *Engine, j: *const Job) !?btc.Hash {
        e.mutex.lock();
        const parent = if (e.waitingOnFastParentLocked(j)) e.current.?.prev else null;
        e.mutex.unlock();
        const hash = parent orelse return null;
        var response = e.rpc.regular("getchaintips", .{}) catch return null;
        defer response.deinit();
        const tips = rt.get(response.value, "result");
        if (tips != .array) return null;
        for (tips.array.items) |tip| {
            if (!std.mem.eql(u8, rt.str(rt.get(tip, "status")), "invalid")) continue;
            const invalid = btc.hashFromDisplay(rt.str(rt.get(tip, "hash"))) catch continue;
            if (std.mem.eql(u8, &invalid, &hash) and try e.gbtMatchesCoreTip(j)) return hash;
        }
        return null;
    }
    fn appliedTipLocked(e: *Engine, tip: ?btc.Hash) bool {
        const hash = tip orelse return false;
        const applied = e.applied_gbt orelse return false;
        const current = e.current orelse return false;
        return e.online and !current.fast and std.mem.eql(u8, &hash, &applied.prev) and
            std.mem.eql(u8, &hash, &current.prev);
    }
    pub fn refresh(e: *Engine, source: []const u8) !void {
        _ = try e.refreshFromRpc(source, null);
    }
    fn refreshFromRpc(e: *Engine, source: []const u8, zmq_tip: ?btc.Hash) !bool {
        e.rpc_refresh_mutex.lock();
        defer e.rpc_refresh_mutex.unlock();
        e.mutex.lock();
        const failure_epoch = e.failure_epoch;
        const skip = e.appliedTipLocked(zmq_tip);
        e.mutex.unlock();
        if (skip) {
            rt.debugLog("template_refresh_skipped", .{ .source = source, .reason = "already_applied_tip" });
            return false;
        }

        try e.rpc.guard();
        e.mutex.lock();
        const skip_after_guard = failure_epoch == e.failure_epoch and e.appliedTipLocked(zmq_tip);
        const request_generation = e.gbt_generation;
        e.mutex.unlock();
        if (skip_after_guard) {
            rt.debugLog("template_refresh_skipped", .{ .source = source, .reason = "tip_applied_during_guard" });
            return false;
        }

        var response = try e.rpc.regular("getblocktemplate", .{.{ .rules = [_][]const u8{"segwit"} }});
        defer response.deinit();
        const result = rt.get(response.value, "result");
        e.mutex.lock();
        const superseded = failure_epoch != e.failure_epoch or
            (e.gbt_generation != request_generation and
                !std.mem.eql(u8, e.longpoll_id, rt.str(rt.get(result, "longpollid"))));
        e.mutex.unlock();
        if (superseded) {
            rt.debugLog("template_response_superseded", .{ .source = source });
            return true;
        }
        // Transaction parsing and job construction can be expensive for a large
        // mempool. Keep the publication lock available to the P2P fast path.
        const job = try e.buildJob(result, source);
        defer job.release();
        e.mutex.lock();
        const duplicate = if (e.applied_gbt) |applied|
            e.online and e.gbt_generation != request_generation and applied.matches(job) and
                std.mem.eql(u8, e.longpoll_id, rt.str(rt.get(result, "longpollid")))
        else
            false;
        e.mutex.unlock();
        if (duplicate) {
            rt.debugLog("template_response_superseded", .{ .source = source });
            return true;
        }
        if (!try e.gbtMatchesCoreTip(job)) {
            rt.debugLog("template_refresh_skipped", .{ .source = source, .reason = "gbt_tip_superseded" });
            return error.SupersededGbt;
        }
        const invalid_parent = try e.coreInvalidFastParent(job);
        e.refresh_mutex.lock();
        defer e.refresh_mutex.unlock();
        e.mutex.lock();
        const superseded_after_build = failure_epoch == e.failure_epoch and e.gbt_generation != request_generation and
            !std.mem.eql(u8, e.longpoll_id, rt.str(rt.get(result, "longpollid")));
        e.mutex.unlock();
        if (superseded_after_build) {
            e.requestRefresh();
            return true;
        }
        try e.applyJobWithCoreVerdict(job, rt.str(rt.get(result, "longpollid")), failure_epoch, invalid_parent);
        return true;
    }
    fn buildJob(e: *Engine, result: std.json.Value, source: []const u8) !*Job {
        e.mutex.lock();
        const reuse = if (e.verified) |v| v.txs.retain() else null;
        e.mutex.unlock();
        defer if (reuse) |v| v.release();
        return Job.fromGbt(e.config, result, e.nextId(), reuse, source);
    }
    fn applyResponse(e: *Engine, result: std.json.Value, source: []const u8, failure_epoch: u64) !void {
        const job = try e.buildJob(result, source);
        defer job.release();
        try e.applyJob(job, rt.str(rt.get(result, "longpollid")), failure_epoch);
    }
    /// Caller holds refresh_mutex, serializing publication with failed().
    fn applyJob(e: *Engine, j: *Job, lp: []const u8, failure_epoch: u64) !void {
        try e.applyJobWithCoreVerdict(j, lp, failure_epoch, null);
    }
    fn applyJobWithCoreVerdict(e: *Engine, j: *Job, lp: []const u8, failure_epoch: u64, invalid_parent: ?btc.Hash) !void {
        e.mutex.lock();
        if (failure_epoch != e.failure_epoch) {
            const current_failure_epoch = e.failure_epoch;
            e.mutex.unlock();
            // Only a request started after the latest failure may restore
            // readiness or restart the grace period for existing assignments.
            e.requestRefresh();
            rt.debugLog("template_response_superseded", .{ .source = j.source, .request_failure_epoch = failure_epoch, .failure_epoch = current_failure_epoch });
            return;
        }
        const resume_work = e.current != null and !e.online;
        e.mutex.unlock();
        const lp_copy = if (lp.len > 0) try rt.alloc.dupe(u8, lp) else "";
        errdefer if (lp_copy.len > 0) rt.alloc.free(lp_copy);
        e.activity.confirm(j.prev, j.height - 1);
        // After grace expires clients can have discarded every assignment.
        // An unchanged GBT must still receive a new public id and clean notify.
        _ = try e.publishWithCoreVerdict(j, if (resume_work) .recovery else .template, lp_copy, invalid_parent);
    }
    fn failed(e: *Engine, source: []const u8, err: anyerror, generation: u64) void {
        e.refresh_mutex.lock();
        defer e.refresh_mutex.unlock();
        e.mutex.lock();
        if (generation == e.gbt_generation) e.recordFailureLocked(err);
        e.mutex.unlock();
        rt.warn("template refresh failed", .{ .source = source, .reason = @errorName(err) });
    }
    fn recordFailureLocked(e: *Engine, err: anyerror) void {
        e.failure_epoch += 1;
        e.online = false;
        if (e.failure_since == null) e.failure_since = if (e.last_rpc_ok > 0) e.last_rpc_ok else rt.mono();
        const permanent = !(err == error.RpcTimeout or err == error.RpcHttpError or err == error.RpcRejected or err == error.ConnectionRefused or err == error.ConnectionResetByPeer or err == error.ConnectionTimedOut or err == error.HttpConnectionClosing or err == error.ReadFailed or err == error.UnexpectedEndOfStream);
        if (permanent) e.failure_since = rt.mono() - e.config.bitcoind.failure_grace_ms;
    }
    pub fn start(e: *Engine) !void {
        try e.refresh("startup");
        try e.spawnWorkers({}, spawnEngineThread);
    }
    fn spawnWorkers(e: *Engine, context: anytype, comptime spawn: anytype) !void {
        e.maintenance = try spawn(context, maintenanceLoop, .{e});
        errdefer {
            rt.stopping.store(true, .release);
            e.join();
        }
        e.longpoll = try spawn(context, longpollLoop, .{e});
        e.network_hashrate_thread = try spawn(context, networkHashRateLoop, .{e});
        e.rpc_health_thread = try spawn(context, rpcHealthLoop, .{e});
    }
    pub fn join(e: *Engine) void {
        e.mutex.lock();
        e.maintenance_wake.signal(rt.io);
        e.mutex.unlock();
        if (e.network_hashrate_thread) |t| {
            t.join();
            e.network_hashrate_thread = null;
        }
        if (e.rpc_health_thread) |t| {
            t.join();
            e.rpc_health_thread = null;
        }
        if (e.maintenance) |t| {
            t.join();
            e.maintenance = null;
        }
        if (e.longpoll) |t| {
            t.join();
            e.longpoll = null;
        }
    }
    fn maintenanceLoop(e: *Engine) void {
        var retry_at: ?i64 = null;
        var retry_delay: i64 = 250;
        const never = std.math.maxInt(i64);
        while (!rt.stopping.load(.acquire)) {
            e.mutex.lock();
            e.pruneLocked();
            const now = rt.mono();
            const retry_due = now >= (retry_at orelse never);
            const zmq = e.zmq_requested;
            const requested = e.refresh_requested;
            const independent_refresh = requested or retry_due;
            if (!independent_refresh and zmq == null) {
                var due = retry_at orelse never;
                for (e.entries.items) |entry| due = @min(due, entry.expires);
                const timeout: std.Io.Timeout = if (due == never) .none else rt.timeout(@max(0, due - now));
                // join() takes this mutex before signaling, so shutdown cannot
                // race between the stop check and registration as a waiter.
                if (!rt.stopping.load(.acquire)) e.maintenance_wake.waitTimeout(rt.io, &e.mutex.inner, timeout) catch {};
                e.mutex.unlock();
                continue;
            }
            e.refresh_requested = false;
            e.zmq_requested = null;
            const generation = e.gbt_generation;
            e.mutex.unlock();
            const source = if (zmq) |event| (if (event.topics & 1 != 0) "zmq_hashblock" else "zmq_rawblock") else if (retry_due) "rpc_retry" else "event";
            const zmq_tip = if (!independent_refresh) zmq.?.hash else null;
            const refreshed = e.refreshFromRpc(source, zmq_tip) catch |err| {
                if (err != error.SupersededGbt) e.failed(source, err, generation);
                retry_at = rt.mono() + retry_delay;
                retry_delay = @min(retry_delay * 2, 5000);
                continue;
            };
            if (refreshed) {
                retry_at = null;
                retry_delay = 250;
            }
        }
    }
    fn longpollLoop(e: *Engine) void {
        while (!rt.stopping.load(.acquire)) {
            e.mutex.lock();
            const generation = e.gbt_generation;
            e.mutex.unlock();
            e.longpollOnce(generation) catch |err| {
                if (!rt.stopping.load(.acquire)) {
                    e.failed("longpoll", err, generation);
                    e.requestRefresh();
                }
                rt.sleep(200);
            };
        }
    }

    fn duplicateLongpollLocked(e: *Engine, request: LongpollRequest, tip: ?btc.Hash, response_id: []const u8) ?AppliedGbt {
        if (request.failure_epoch != e.failure_epoch or request.gbt_generation == e.gbt_generation or
            std.mem.eql(u8, request.id, e.longpoll_id) or !std.mem.eql(u8, response_id, e.longpoll_id) or
            !e.appliedTipLocked(tip)) return null;
        const applied = e.applied_gbt.?;
        return if (applied.from_longpoll) null else applied;
    }
    fn longpollOnce(e: *Engine, generation: u64) !void {
        const request = blk: {
            e.mutex.lock();
            defer e.mutex.unlock();
            // A successful probe may rearm Longpoll without restoring work.
            const can_request = e.online or e.last_probe_epoch == e.failure_epoch;
            break :blk LongpollRequest{
                .id = try rt.alloc.dupe(u8, if (can_request and generation == e.gbt_generation) e.longpoll_id else ""),
                .failure_epoch = e.failure_epoch,
                .gbt_generation = e.gbt_generation,
            };
        };
        const id = request.id;
        defer rt.alloc.free(id);
        if (id.len == 0) {
            rt.sleep(200);
            return;
        }
        var response = try e.rpc.longpoll(.{.{ .rules = [_][]const u8{"segwit"}, .longpollid = id }});
        defer response.deinit();
        if (rt.stopping.load(.acquire)) return;
        const result = rt.get(response.value, "result");
        const response_id = rt.str(rt.get(result, "longpollid"));
        const tip: ?btc.Hash = btc.hashFromDisplay(rt.str(rt.get(result, "previousblockhash"))) catch null;
        e.mutex.lock();
        const possible_duplicate = e.duplicateLongpollLocked(request, tip, response_id) != null;
        e.mutex.unlock();

        var candidate = if (possible_duplicate) try e.buildJob(result, "longpoll") else null;
        defer if (candidate) |job| job.release();
        if (candidate) |job| {
            e.mutex.lock();
            const applied = e.duplicateLongpollLocked(request, tip, response_id);
            e.mutex.unlock();
            if (applied) |known| {
                if (known.matches(job)) {
                    rt.debugLog("template_refresh_skipped", .{ .source = "longpoll", .reason = "identical_applied_gbt" });
                    return;
                }
            }
        }
        e.mutex.lock();
        const guard_generation = e.gbt_generation;
        e.mutex.unlock();
        try e.rpc.guard();
        e.mutex.lock();
        const pre_outage = request.failure_epoch != e.failure_epoch;
        e.mutex.unlock();
        if (pre_outage) {
            rt.debugLog("template_response_superseded", .{ .source = "longpoll" });
            return;
        }
        if (candidate == null) candidate = try e.buildJob(result, "longpoll");
        if (!try e.gbtMatchesCoreTip(candidate.?)) {
            rt.debugLog("template_refresh_skipped", .{ .source = "longpoll", .reason = "gbt_tip_superseded" });
            e.requestRefresh();
            return;
        }
        const invalid_parent = try e.coreInvalidFastParent(candidate.?);
        e.refresh_mutex.lock();
        defer e.refresh_mutex.unlock();
        e.mutex.lock();
        const failed_since_request = request.failure_epoch != e.failure_epoch;
        const superseded = guard_generation != e.gbt_generation or
            (!std.mem.eql(u8, e.longpoll_id, id) and !std.mem.eql(u8, e.longpoll_id, response_id));
        e.mutex.unlock();
        if (superseded and !failed_since_request) {
            e.requestRefresh();
            return;
        }
        try e.applyJobWithCoreVerdict(candidate.?, response_id, request.failure_epoch, invalid_parent);
    }
    fn gbtMatchesCoreTip(e: *Engine, job: *const Job) !bool {
        if (job.height == 0) return false;
        var response = try e.rpc.regular("getblockchaininfo", .{});
        defer response.deinit();
        const result = rt.get(response.value, "result");
        const blocks = rt.get(result, "blocks");
        const tip = btc.hashFromDisplay(rt.str(rt.get(result, "bestblockhash"))) catch return false;
        return blocks == .integer and blocks.integer >= 0 and
            @as(u64, @intCast(blocks.integer)) == job.height - 1 and
            std.mem.eql(u8, &tip, &job.prev);
    }
    /// No RPC or miner socket writes in the speculative header path.
    pub fn fastHeader(e: *Engine, h: [80]u8, peer: []const u8) !FastHeaderResult {
        e.refresh_mutex.lock();
        defer e.refresh_mutex.unlock();
        const network = try e.config.chain();
        const hash = btc.hash(&h);
        const version = std.mem.readInt(u32, h[0..4], .little);
        const time = std.mem.readInt(u32, h[68..72], .little);
        const bits = std.mem.readInt(u32, h[72..76], .little);
        const proof_target = btc.target(bits) catch return .{ .hash = hash, .published = false };
        const pow_limit = if (network == .regtest) (@as(u256, 1) << 255) - 1 else (@as(u256, 1) << 224) - 1;
        if (proof_target > pow_limit or !btc.meets(hash, proof_target) or time > @as(u64, @intCast(@divFloor(rt.now(), 1000))) + 7200) return .{ .hash = hash, .published = false };
        e.activity.remember(hash, peer);
        e.mutex.lock();
        if (e.current) |current| if (current.fast and std.mem.eql(u8, &current.prev, &hash)) {
            e.mutex.unlock();
            return .{ .hash = hash, .published = false };
        };
        const verified = if (e.verified) |v| v.retain() else {
            e.mutex.unlock();
            return .{ .hash = hash, .published = false };
        };
        const ready = e.online and !e.workPausedLocked() and
            (e.rejected_fast_parent == null or !std.mem.eql(u8, &hash, &e.rejected_fast_parent.?));
        e.mutex.unlock();
        defer verified.release();
        // Record a real announcement even when GBT won the race to this tip.
        if (std.mem.eql(u8, &hash, &verified.prev)) {
            e.activity.record(hash, verified.height - 1, peer, false, true);
            return .{ .hash = hash, .published = false };
        }
        if (!ready or verified.height == 0x7fffffff or !std.mem.eql(u8, h[4..36], &verified.prev) or bits != verified.bits or time < verified.min_time or time > @as(u64, @intCast(@divFloor(rt.now(), 1000))) + 7200) return .{ .hash = hash, .published = false };
        if (network == .mainnet and @as(i32, @bitCast(version)) < 4) return .{ .hash = hash, .published = false };
        if (network == .testnet or (network == .regtest and !e.config.p2p.allow_regtest_fast) or verified.required != 0 or (verified.height + 1) % 2016 == 0) {
            e.activity.record(hash, verified.height, peer, false, false);
            return .{ .hash = hash, .published = false };
        }
        const min_time = @max(verified.min_time, time + 1);
        const now: u32 = @intCast(@divFloor(rt.now(), 1000));
        const j = try Job.empty(e.config, e.nextId(), verified.height + 1, verified.version, bits, @max(now, min_time), min_time, hash, peer);
        defer j.release();
        const published = try e.publish(j, .fast, null);
        e.activity.record(hash, verified.height, peer, published, false);
        return .{ .hash = hash, .published = published };
    }
};

fn spawnEngineThread(_: void, comptime entry: anytype, args: anytype) !std.Thread {
    return std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, entry, args);
}

const StartupThreadProbe = struct {
    started: std.atomic.Value(bool) = .init(false),
    stopped: std.atomic.Value(bool) = .init(false),

    fn run(probe: *StartupThreadProbe) void {
        probe.started.store(true, .release);
        while (!rt.stopping.load(.acquire)) rt.sleep(1);
        probe.stopped.store(true, .release);
    }
};

const StartupThreadSpawner = struct {
    calls: usize = 0,
    fail_at: usize,
    probes: [3]StartupThreadProbe = .{ .{}, .{}, .{} },

    fn spawn(spawner: *StartupThreadSpawner, comptime _: anytype, _: anytype) !std.Thread {
        const next_call = spawner.calls + 1;
        if (next_call == spawner.fail_at) {
            const deadline = rt.mono() + 5000;
            while (true) {
                var all_started = true;
                for (spawner.probes[0..spawner.calls]) |*probe| {
                    if (!probe.started.load(.acquire)) all_started = false;
                }
                if (all_started) return error.InjectedThreadSpawnFailure;
                if (rt.mono() >= deadline) return error.StartupTestWorkerTimeout;
                rt.sleep(1);
            }
        }
        spawner.calls = next_call;
        return std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, StartupThreadProbe.run, .{&spawner.probes[spawner.calls - 1]});
    }
};

fn expectPartialStartupFailureJoinsWorkers(fail_at: usize) !void {
    const prior_stopping = rt.stopping.swap(false, .acq_rel);
    defer rt.stopping.store(prior_stopping, .release);

    const fixtures = @import("job_tests.zig");
    const c = fixtures.setup();
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var spawner: StartupThreadSpawner = .{ .fail_at = fail_at };

    try std.testing.expectError(error.InjectedThreadSpawnFailure, e.spawnWorkers(&spawner, StartupThreadSpawner.spawn));
    try std.testing.expect(rt.stopping.load(.acquire));
    try std.testing.expectEqual(fail_at, spawner.calls + 1);
    for (spawner.probes[0..spawner.calls]) |probe| {
        try std.testing.expect(probe.started.load(.acquire));
        try std.testing.expect(probe.stopped.load(.acquire));
    }
    try std.testing.expect(e.maintenance == null);
    try std.testing.expect(e.longpoll == null);
    try std.testing.expect(e.network_hashrate_thread == null);
}

test "Engine joins workers after partial startup spawn failure" {
    try expectPartialStartupFailureJoinsWorkers(2);
    try expectPartialStartupFailureJoinsWorkers(3);
    try expectPartialStartupFailureJoinsWorkers(4);
}

test "duplicate P2P header does not publish a second fast job" {
    const fixtures = @import("job_tests.zig");
    var c = fixtures.setup();
    c.p2p.allow_regtest_fast = true;
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    try e.applyResponse(parsed.value, "startup", e.failure_epoch);

    const current = e.current.?;
    var header: [80]u8 = @splat(0);
    std.mem.writeInt(u32, header[0..4], 0x20000000, .little);
    @memcpy(header[4..36], &current.prev);
    std.mem.writeInt(u32, header[68..72], current.min_time, .little);
    std.mem.writeInt(u32, header[72..76], current.bits, .little);
    const target = try btc.target(current.bits);
    var found = false;
    for (0..1000) |nonce| {
        std.mem.writeInt(u32, header[76..80], @intCast(nonce), .little);
        if (btc.meets(btc.hash(&header), target)) {
            found = true;
            break;
        }
    }
    try std.testing.expect(found);

    const first = try e.fastHeader(header, "8.8.8.8:8333");
    try std.testing.expect(first.published);
    const published_id = e.current.?.id;
    const epoch = e.epoch;
    const duplicate = try e.fastHeader(header, "1.1.1.1:8333");
    try std.testing.expect(!duplicate.published);
    try std.testing.expectEqual(published_id, e.current.?.id);
    try std.testing.expectEqual(epoch, e.epoch);
    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const events = try e.activity.snapshot(arena.allocator(), .management, 64);
    try std.testing.expectEqual(@as(usize, 1), events.len);
    try std.testing.expectEqualStrings("8.8.8.8:8333", events[0].peer.?);
}

const TestNotification = struct {
    job_id: u64 = 0,
    clean: bool = false,

    fn capture(context: *anyopaque, job: *Job, clean: bool) void {
        const notification: *TestNotification = @ptrCast(@alignCast(context));
        notification.* = .{ .job_id = job.id, .clean = clean };
    }
};

test "published IDs follow publication order when candidates finish out of order" {
    const fixtures = @import("job_tests.zig");
    const c = fixtures.setup();
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const first = try e.buildJob(parsed.value, "longpoll");
    defer first.release();
    try parsed.value.object.put(parsed.arena.allocator(), "curtime", .{ .integer = rt.int(rt.get(parsed.value, "curtime"), 0) + 1 });
    const second = try e.buildJob(parsed.value, "event");
    defer second.release();
    try e.applyJob(second, "second", e.failure_epoch);
    const published = e.snapshot().jobId;
    try e.applyJob(first, "first", e.failure_epoch);
    try std.testing.expect(e.snapshot().jobId > published);
}

test "submitold false invalidates old work once even if the GBT fingerprint is unchanged" {
    const fixtures = @import("job_tests.zig");
    const c = fixtures.setup();
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var notification: TestNotification = .{};
    e.notify_context = &notification;
    e.notify = TestNotification.capture;
    var parsed = try fixtures.template();
    defer parsed.deinit();
    try e.applyResponse(parsed.value, "startup", e.failure_epoch);

    for (0..2) |_| {
        const original = e.snapshot().jobId;
        try parsed.value.object.put(parsed.arena.allocator(), "submitold", .{ .bool = false });
        try e.applyResponse(parsed.value, "longpoll", e.failure_epoch);
        const clean = e.snapshot().jobId;
        try std.testing.expect(clean != original);
        try std.testing.expectEqual(TestNotification{ .job_id = clean, .clean = true }, notification);
        try std.testing.expect(!e.live(original) and e.live(clean));
        try e.applyResponse(parsed.value, "event", e.failure_epoch);
        try std.testing.expectEqual(clean, e.snapshot().jobId);
        try parsed.value.object.put(parsed.arena.allocator(), "submitold", .{ .bool = true });
        try e.applyResponse(parsed.value, "event", e.failure_epoch);
        try std.testing.expect(e.live(clean));
    }
}

test "non-clean same-parent GBT preserves fast work without a retirement deadline" {
    const fixtures = @import("job_tests.zig");
    for ([_]bool{ false, true }) |submit_old| {
        var c = fixtures.setup();
        c.stratum.late_share_grace_ms = 0;
        c.runtime.retired_job_max_age_secs = 1;
        var rpc = Rpc.init(&c);
        defer rpc.deinit();
        var e = Engine.init(&c, &rpc);
        defer e.deinit();
        var notification: TestNotification = .{};
        e.notify_context = &notification;
        e.notify = TestNotification.capture;
        var parsed = try fixtures.template();
        defer parsed.deinit();
        try e.applyResponse(parsed.value, "startup", e.failure_epoch);
        const original = e.current.?;
        const fast = try Job.empty(&c, e.nextId(), original.height + 1, original.version, original.bits, original.time, original.min_time, @splat(2), "peer");
        defer fast.release();
        try std.testing.expect(try e.publish(fast, .fast, null));

        const obj = &parsed.value.object;
        const a = parsed.arena.allocator();
        try obj.put(a, "previousblockhash", .{ .string = "0202020202020202020202020202020202020202020202020202020202020202" });
        try obj.put(a, "height", .{ .integer = fast.height });
        try obj.put(a, "submitold", .{ .bool = submit_old });
        try e.applyResponse(parsed.value, "longpoll", e.failure_epoch);

        try std.testing.expectEqual(TestNotification{ .job_id = e.current.?.id, .clean = false }, notification);
        try std.testing.expectEqual(WorkStatus.live, e.workStatus(fast.id));
        const retained = e.entries.items[e.entries.items.len - 2];
        try std.testing.expectEqual(fast, retained.job);
        try std.testing.expectEqual(std.math.maxInt(i64), retained.expires);
        try std.testing.expectEqual(std.math.maxInt(i64), retained.shares_until);

        try obj.put(a, "curtime", .{ .integer = @as(i64, fast.time) + 1 });
        try obj.put(a, "submitold", .{ .bool = true });
        try e.applyResponse(parsed.value, "zmq_hashblock", e.failure_epoch);
        try std.testing.expectEqual(TestNotification{ .job_id = e.current.?.id, .clean = false }, notification);
        try std.testing.expectEqual(WorkStatus.live, e.workStatus(fast.id));
        try std.testing.expectEqual(std.math.maxInt(i64), e.entries.items[e.entries.items.len - 3].expires);
    }
}

test "fast work has no confirmation timeout and expired RPC recovery accepts verified old-tip GBT" {
    const fixtures = @import("job_tests.zig");
    var c = fixtures.setup();
    c.bitcoind.failure_grace_ms = 500;
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var notification: TestNotification = .{};
    e.notify_context = &notification;
    e.notify = TestNotification.capture;
    var parsed = try fixtures.template();
    defer parsed.deinit();
    try e.applyResponse(parsed.value, "startup", e.failure_epoch);
    const full = e.current.?;
    const fast = try Job.empty(&c, e.nextId(), full.height + 1, full.version, full.bits, full.time, full.min_time, full.prev, "peer");
    defer fast.release();
    try std.testing.expect(try e.publish(fast, .fast, null));

    try std.testing.expect(!e.workPaused());
    try std.testing.expect(e.live(fast.id));
    try std.testing.expectEqual(fast.id, notification.job_id);

    e.online = false;
    e.failure_since = rt.mono() - 501;
    try std.testing.expect(e.acquire() == null);
    try e.applyResponse(parsed.value, "rpc_retry", e.failure_epoch);
    try std.testing.expect(e.current.? != fast);
    try std.testing.expectEqual(TestNotification{ .job_id = e.current.?.id, .clean = true }, notification);
    try std.testing.expectEqual(WorkStatus.block_only, e.workStatus(fast.id));
}

test "fast work remains block-only after an authoritative clean job" {
    const fixtures = @import("job_tests.zig");
    for (0..2) |case| {
        var c = fixtures.setup();
        c.runtime.max_retained_transaction_bytes = 0;
        var rpc = Rpc.init(&c);
        defer rpc.deinit();
        var e = Engine.init(&c, &rpc);
        defer e.deinit();
        var parsed = try fixtures.template();
        defer parsed.deinit();
        try parsed.value.object.put(parsed.arena.allocator(), "submitold", .{ .bool = false });
        const full = try e.buildJob(parsed.value, "event");
        defer full.release();
        const fast = try Job.empty(&c, e.nextId(), if (case == 1) full.height - 1 else full.height, full.version, full.bits, full.time, full.min_time, @splat(3), "peer");
        defer fast.release();
        try std.testing.expect(try e.publish(fast, .fast, null));
        // Simulate a nonempty mandatory transaction set over the configured budget.
        full.txs.raw = try rt.alloc.realloc(full.txs.raw, 1);
        try e.applyJob(full, "full", e.failure_epoch);
        try std.testing.expectEqual(WorkStatus.block_only, e.workStatus(fast.id));
        try std.testing.expect(!e.live(fast.id) and e.live(full.id));
    }
}

test "unchanged GBT republishes clean work after RPC grace expires" {
    const fixtures = @import("job_tests.zig");
    var c = fixtures.setup();
    c.bitcoind.failure_grace_ms = 500;
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var notification: TestNotification = .{};
    e.notify_context = &notification;
    e.notify = TestNotification.capture;
    var parsed = try fixtures.template();
    defer parsed.deinit();
    try e.applyResponse(parsed.value, "test", e.failure_epoch);
    const original = e.current.?.retain();
    defer original.release();
    e.online = false;
    e.failure_since = rt.mono() - 501;
    try std.testing.expect(e.acquire() == null);
    try e.applyResponse(parsed.value, "test", e.failure_epoch);
    try std.testing.expect(e.current.?.id != original.id);
    try std.testing.expectEqual(TestNotification{ .job_id = e.current.?.id, .clean = true }, notification);
    try std.testing.expectEqualSlices(u8, &original.fingerprint, &e.current.?.fingerprint);
    const resumed_id = e.current.?.id;
    try e.applyResponse(parsed.value, "test", e.failure_epoch);
    try std.testing.expectEqual(resumed_id, e.current.?.id);
    try std.testing.expectEqual(@as(u64, 2), e.epoch);
}

test "only a verified tip change wakes candidates waiting for a parent" {
    const Probe = struct {
        calls: usize = 0,
        tip: btc.Hash = undefined,

        fn capture(context: *anyopaque, hash: btc.Hash) void {
            const probe: *@This() = @ptrCast(@alignCast(context));
            probe.calls += 1;
            probe.tip = hash;
        }
    };
    const fixtures = @import("job_tests.zig");
    const c = fixtures.setup();
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var probe: Probe = .{};
    e.tip_context = &probe;
    e.tip_changed = Probe.capture;
    var parsed = try fixtures.template();
    defer parsed.deinit();
    try e.applyResponse(parsed.value, "startup", e.failure_epoch);
    const old = e.current.?;
    try std.testing.expectEqual(old.prev, probe.tip);
    const tip: btc.Hash = @splat(2);
    const fast = try Job.empty(&c, e.nextId(), old.height + 1, old.version, old.bits, old.time, old.min_time, tip, "peer");
    defer fast.release();
    try std.testing.expect(try e.publish(fast, .fast, null));
    try std.testing.expectEqual(@as(usize, 1), probe.calls);
    try parsed.value.object.put(parsed.arena.allocator(), "previousblockhash", .{ .string = "0202020202020202020202020202020202020202020202020202020202020202" });
    try parsed.value.object.put(parsed.arena.allocator(), "height", .{ .integer = old.height + 1 });
    try e.applyResponse(parsed.value, "longpoll", e.failure_epoch);
    try std.testing.expectEqual(tip, probe.tip);
    try std.testing.expect(e.live(fast.id));
    try parsed.value.object.put(parsed.arena.allocator(), "submitold", .{ .bool = false });
    try e.applyResponse(parsed.value, "event", e.failure_epoch);
    try std.testing.expectEqual(@as(usize, 2), probe.calls);
    try std.testing.expectEqual(WorkStatus.block_only, e.workStatus(fast.id));
}

test "ZMQ dedup requires an applied GBT and an unambiguous notification" {
    const fixtures = @import("job_tests.zig");
    const c = fixtures.setup();
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var parsed = try fixtures.template();
    defer parsed.deinit();

    const full = try e.buildJob(parsed.value, "longpoll");
    defer full.release();
    const fast = try Job.empty(&c, e.nextId(), full.height, full.version, full.bits, full.time, full.min_time, full.prev, "peer");
    defer fast.release();
    try std.testing.expectEqual(full.fingerprint, fast.fingerprint);
    try std.testing.expect(try e.publish(fast, .fast, null));

    e.requestZmqRefresh(full.prev, false);
    e.requestZmqRefresh(full.prev, true);
    try std.testing.expectEqual(@as(u8, 3), e.zmq_requested.?.topics);
    try std.testing.expect(!e.appliedTipLocked(e.zmq_requested.?.hash));
    try e.applyResponse(parsed.value, "longpoll", e.failure_epoch);
    try std.testing.expect(e.appliedTipLocked(e.zmq_requested.?.hash));
    try std.testing.expect(!e.current.?.fast);
    const generation = e.gbt_generation;
    try e.applyResponse(parsed.value, "event", e.failure_epoch);
    try std.testing.expectEqual(generation, e.gbt_generation);

    e.requestZmqRefresh(@splat(2), false);
    e.requestZmqRefresh(full.prev, true);
    try std.testing.expect(!e.appliedTipLocked(e.zmq_requested.?.hash));
    try std.testing.expectEqual(@as(u64, 4), e.zmq_notifications.load(.monotonic));
    e.online = false;
    try std.testing.expect(!e.appliedTipLocked(full.prev));
}

test "late RPC successes cannot restore readiness or reset an expired failure grace" {
    const fixtures = @import("job_tests.zig");
    var c = fixtures.setup();
    c.bitcoind.failure_grace_ms = 500;
    var rpc = Rpc.init(&c);
    defer rpc.deinit();
    var e = Engine.init(&c, &rpc);
    defer e.deinit();
    var notification: TestNotification = .{};
    e.notify_context = &notification;
    e.notify = TestNotification.capture;
    var parsed = try fixtures.template();
    defer parsed.deinit();
    try parsed.value.object.put(parsed.arena.allocator(), "longpollid", .{ .string = "initial" });
    try e.applyResponse(parsed.value, "startup", e.failure_epoch);
    const original = e.snapshot();
    const in_flight_epoch = e.failure_epoch;
    e.failed("event", error.HttpConnectionClosing, e.gbt_generation);
    e.failure_since = rt.mono() - 501;
    const failure_since = e.failure_since;
    try parsed.value.object.put(parsed.arena.allocator(), "height", .{ .integer = 103 });
    try parsed.value.object.put(parsed.arena.allocator(), "longpollid", .{ .string = "late" });
    for ([_][]const u8{ "event", "longpoll" }) |source| {
        try e.applyResponse(parsed.value, source, in_flight_epoch);
        const offline = e.snapshot();
        try std.testing.expect(!offline.ready and !offline.rpc);
        try std.testing.expectEqual(original.jobId, offline.jobId);
        try std.testing.expectEqual(original.epoch, offline.epoch);
        try std.testing.expectEqual(original.lastRefreshMs, offline.lastRefreshMs);
        try std.testing.expectEqual(failure_since, e.failure_since);
        try std.testing.expectEqualStrings("initial", e.longpoll_id);
        try std.testing.expect(e.acquire() == null);
        try std.testing.expect(!e.live(original.jobId));
        try std.testing.expect(e.refresh_requested);
        e.refresh_requested = false;
    }
    // A second failure also invalidates requests started after the first one,
    // while preserving the start of the original grace interval.
    const retry_epoch = e.failure_epoch;
    e.failed("event", error.RpcHttpError, e.gbt_generation);
    try e.applyResponse(parsed.value, "rpc_retry", retry_epoch);
    try std.testing.expect(!e.snapshot().ready);
    try std.testing.expectEqual(failure_since, e.failure_since);
    try e.applyResponse(parsed.value, "rpc_retry", e.failure_epoch);
    try std.testing.expect(e.snapshot().ready and e.snapshot().rpc);
    try std.testing.expect(e.failure_since == null);
    try std.testing.expect(e.current.?.id != original.jobId);
    try std.testing.expectEqual(TestNotification{ .job_id = e.current.?.id, .clean = true }, notification);
    try std.testing.expectEqualStrings("late", e.longpoll_id);
}

test "reissues share payload ownership without modifying published work" {
    const fixtures = @import("job_tests.zig");
    const c = fixtures.setup();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const original = try Job.fromGbt(&c, parsed.value, 1, null, "test");
    defer original.release();
    const copy = try original.reissue(2);
    defer copy.release();
    try std.testing.expect(copy.parent == original);
    try std.testing.expect(copy.txs == original.txs);
    try std.testing.expectEqual(@as(u64, 1), original.id);
}
