const std = @import("std");
const rt = @import("runtime.zig");
const p2p = @import("p2p.zig");
const Config = @import("config.zig").Config;
const Engine = @import("engine.zig").Engine;
const Label = @import("metrics.zig").Label;

pub const Settings = struct { enabled: bool = true, targetPeers: u16 = 30, inactiveHours: u16 = 24, enableIpv6: bool = false, fixedInactiveHours: u16 = 24 };
pub const SettingsPatch = struct { enabled: ?bool = null, targetPeers: ?u16 = null, inactiveHours: ?u16 = null, enableIpv6: ?bool = null, fixedInactiveHours: ?u16 = null };
pub const ImportResult = struct { added: usize = 0, skippedDuplicate: usize = 0, skippedExisting: usize = 0, skippedBlocked: usize = 0 };
const BlockReason = enum { unknown, removed, retry_expired, fixed_inactive, auto_inactive };
const Blocked = struct { peer: Label, reason: BlockReason = .unknown, blockedMs: ?i64 = null };
const Record = struct { peer: Label, fixed: bool = false, automatic: bool = false, configured: bool = false, wins: u64 = 0, last_win: i64 = 0, fixed_since: i64 = 0, selected: i64 = 0 };
const max_candidates = 4096;
const State = struct { version: u32 = 4, settings: Settings, records: []const AddressRecord, blacklist: []const []const u8 };
fn LoadedState(comptime Entry: type) type {
    return struct { version: u32, settings: Settings, records: []Record, blacklist: []Entry, candidates: []p2p.Candidate = &.{} };
}
const AddressRecord = struct { peer: []const u8, fixed: bool, automatic: bool, wins: u64, last_win: i64, fixed_since: i64, selected: i64 };
const seeds = [_][]const u8{ "seed.bitcoin.sipa.be:8333", "dnsseed.bluematt.me:8333", "seed.bitcoin.jonasschnelli.ch:8333", "seed.bitcoin.sprovoost.nl:8333", "dnsseed.emzy.de:8333", "seed.bitcoin.wiz.biz:8333" };
const discovery_interval_ms = 20_000;
const discovery_parallelism = 2;
const max_discovery_sources = 4;
const max_source_cooldowns = max_candidates * 2 + 256;
const source_success_cooldown_ms: i64 = 30 * 60 * 1000;
const source_failure_cooldown_ms: i64 = 5 * 60 * 1000;
const peer_loss_window_ms = 30_000;
const probe_limit = 4;
const Probe = struct { peer: Label = .{}, instance: u64 = 0 };
const DiscoveryBatch = struct { items: [max_discovery_sources]Label = @splat(.{}), len: usize = 0 };
const Discovery = struct { state: enum { idle, queued, running, paused, disabled } = .idle, startedMs: i64 = 0, completedMs: i64 = 0, candidatesAdded: usize = 0, lastError: []const u8 = "" };
const Status = struct {
    settings: Settings,
    available: bool,
    activePeers: usize,
    blacklistedPeers: usize,
    blacklistedPeerSample: []const []const u8,
    candidatePeers: usize,
    lastDiscoveryMs: i64,
    lastError: []const u8,
    discovery: Discovery,
};
pub const Page = struct { search: []const u8 = "", offset: usize = 0, limit: usize = 50 };
const BlockedRow = struct { peer: []const u8, reason: BlockReason, blockedMs: ?i64 };
const CandidateRow = struct { peer: []const u8, lastSeenMs: i64, state: enum { eligible, configured, fixed, automatic, blocked, ipv6_disabled } };

pub const Manager = struct {
    config: *const Config,
    engine: *Engine,
    gate: rt.Mutex = .{},
    settings: Settings,
    records: rt.List(Record),
    blacklist: rt.List(Blocked),
    candidates: rt.List(p2p.Candidate),
    live: rt.List(*p2p.Peer),
    retiring: rt.List(*p2p.Peer),
    next_instance: u64 = 0,
    thread: ?std.Thread = null,
    discovery_thread: ?std.Thread = null,
    probe_thread: ?std.Thread = null,
    discovery_active: [discovery_parallelism]?*p2p.Peer = @splat(null),
    discovery_cooldowns: std.AutoHashMap(Label, i64),
    discovery_wake: std.Io.Condition = .init,
    discovery_requested: bool = false,
    discovery_manual: bool = false,
    discovery_refill: bool = true,
    discovery_generation: u64 = 0,
    discovery_running: bool = false,
    discovery_started_ms: i64 = 0,
    discovery_completed_ms: i64 = 0,
    discovery_added: usize = 0,
    discovery_error: Label = .{},
    probes: [probe_limit]Probe = @splat(.{}),
    stopped: std.atomic.Value(bool) = .init(false),
    healthy: std.atomic.Value(bool) = .init(true),
    path: []const u8,
    address_path: []const u8,
    mirror: []const u8,
    last_discovery: i64 = 0,
    last_error: Label = .{},
    dirty: bool = false,
    address_dirty: bool = false,
    history_dirty: bool = false,
    mirrored_fixed: [128]Label = undefined,
    mirrored_count: ?usize = null,
    mirror_warned: bool = false,
    address_warned: bool = false,
    first_offline_mono: ?i64 = null,
    offline_warned: bool = false,

    const Backup = struct {
        records: []Record,
        blacklist: []Blocked,
        candidates: []p2p.Candidate,
        settings: Settings,
        dirty: bool,
        address_dirty: bool,
        history_dirty: bool,
        discovery_refill: bool,
        fn capture(m: *Manager, a: std.mem.Allocator) !Backup {
            return .{ .records = try a.dupe(Record, m.records.items), .blacklist = try a.dupe(Blocked, m.blacklist.items), .candidates = try a.dupe(p2p.Candidate, m.candidates.items), .settings = m.settings, .dirty = m.dirty, .address_dirty = m.address_dirty, .history_dirty = m.history_dirty, .discovery_refill = m.discovery_refill };
        }
        fn restore(b: Backup, m: *Manager) void {
            m.records.clearRetainingCapacity();
            m.records.appendSliceAssumeCapacity(b.records);
            m.blacklist.clearRetainingCapacity();
            m.blacklist.appendSliceAssumeCapacity(b.blacklist);
            m.candidates.clearRetainingCapacity();
            m.candidates.appendSliceAssumeCapacity(b.candidates);
            m.settings = b.settings;
            m.dirty = b.dirty;
            m.address_dirty = b.address_dirty;
            m.history_dirty = b.history_dirty;
            m.discovery_refill = b.discovery_refill;
        }
    };

    pub fn init(c: *const Config, e: *Engine) !Manager {
        const path = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "p2p-fast-auto.json" });
        errdefer rt.alloc.free(path);
        const address_path = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "p2p-fast-addresses.json" });
        errdefer rt.alloc.free(address_path);
        const mirror = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "p2p-fast-peers.json" });
        errdefer rt.alloc.free(mirror);
        return .{ .config = c, .engine = e, .path = path, .address_path = address_path, .mirror = mirror, .settings = .{ .enabled = c.p2p.auto_enabled, .targetPeers = c.p2p.target_peers, .inactiveHours = c.p2p.inactive_hours, .fixedInactiveHours = c.p2p.fixed_inactive_hours, .enableIpv6 = c.p2p.enable_ipv6 }, .records = rt.List(Record).init(rt.alloc), .blacklist = rt.List(Blocked).init(rt.alloc), .candidates = rt.List(p2p.Candidate).init(rt.alloc), .live = rt.List(*p2p.Peer).init(rt.alloc), .retiring = rt.List(*p2p.Peer).init(rt.alloc), .discovery_cooldowns = std.AutoHashMap(Label, i64).init(rt.alloc) };
    }
    pub fn deinit(m: *Manager) void {
        for (m.live.items) |p| {
            p.deinit();
            rt.alloc.destroy(p);
        }
        m.records.deinit();
        m.blacklist.deinit();
        m.candidates.deinit();
        m.live.deinit();
        m.retiring.deinit();
        m.discovery_cooldowns.deinit();
        rt.alloc.free(m.path);
        rt.alloc.free(m.address_path);
        rt.alloc.free(m.mirror);
    }
    pub fn available(m: *Manager) bool {
        const chain = m.config.chain() catch return false;
        return m.config.p2p.enabled and m.config.api.p2p_fast_peer_uuid != null and (chain == .mainnet or (chain == .regtest and m.config.p2p.regtest_discovery and m.config.p2p.discovery_seeds.len > 0));
    }
    fn record(m: *Manager, peer: []const u8) !*Record {
        if (m.findRecord(peer)) |r| return r;
        if (m.records.items.len >= 4096) {
            var victim: ?usize = null;
            for (m.records.items, 0..) |r, i| if (!r.fixed and !r.automatic and !r.configured and r.wins == 0) {
                victim = i;
                break;
            };
            if (victim) |i| {
                _ = m.records.orderedRemove(i);
            } else return error.PeerHistoryFull;
        }
        try m.records.append(.{ .peer = Label.init(peer) });
        return &m.records.items[m.records.items.len - 1];
    }
    fn findRecord(m: *Manager, peer: []const u8) ?*Record {
        for (m.records.items) |*r| if (std.mem.eql(u8, r.peer.text(), peer)) return r;
        return null;
    }
    fn blacklisted(m: *Manager, text: []const u8) bool {
        return m.blockedIndex(text) != null;
    }
    fn removeCandidate(m: *Manager, text: []const u8) bool {
        for (m.candidates.items, 0..) |candidate, index| if (std.mem.eql(u8, candidate.peer.text(), text)) {
            _ = m.candidates.orderedRemove(index);
            m.address_dirty = true;
            m.updateRefillStateLocked();
            return true;
        };
        return false;
    }
    fn updateRefillStateLocked(m: *Manager) void {
        const was_refilling = m.discovery_refill;
        defer if (!was_refilling and m.discovery_refill) m.discovery_wake.signal(rt.io);
        if (!m.available() or !m.settings.enabled) {
            m.discovery_refill = false;
            return;
        }
        if (m.candidates.items.len < m.refillThreshold()) m.discovery_refill = true else if (m.candidates.items.len >= max_candidates) m.discovery_refill = false;
    }
    fn refillThreshold(m: *Manager) usize {
        return @min(max_candidates, @as(usize, m.settings.targetPeers) * 5);
    }
    fn candidateExcluded(m: *Manager, peer: *const Label) bool {
        return m.blacklisted(peer.text()) or m.findRecord(peer.text()) != null or (!m.settings.enableIpv6 and std.mem.startsWith(u8, peer.text(), "["));
    }
    fn sanitizeCandidatesLocked(m: *Manager) !void {
        var known = std.AutoHashMap(Label, void).init(rt.alloc);
        defer known.deinit();
        try known.ensureTotalCapacity(@intCast(@min(max_candidates, m.candidates.items.len)));
        var retained: usize = 0;
        for (m.candidates.items) |entry| {
            var candidate = entry;
            m.normalizeCandidate(&candidate) catch |err| {
                if (err == error.OutOfMemory) return err;
                m.address_dirty = true;
                continue;
            };
            if (retained == max_candidates or m.candidateExcluded(&candidate.peer) or known.contains(candidate.peer)) {
                m.address_dirty = true;
                continue;
            }
            known.putAssumeCapacity(candidate.peer, {});
            if (!std.mem.eql(u8, entry.peer.text(), candidate.peer.text())) m.address_dirty = true;
            m.candidates.items[retained] = candidate;
            retained += 1;
        }
        m.candidates.shrinkRetainingCapacity(retained);
        m.updateRefillStateLocked();
    }
    fn blockedIndex(m: *Manager, text: []const u8) ?usize {
        for (m.blacklist.items, 0..) |b, i| if (std.mem.eql(u8, b.peer.text(), text)) return i;
        return null;
    }
    fn blacklistPeer(m: *Manager, text: []const u8, reason: BlockReason, now: i64) !void {
        if (m.blacklisted(text)) return;
        _ = m.removeCandidate(text);
        try m.blacklist.append(.{ .peer = Label.init(text), .reason = reason, .blockedMs = now });
    }
    fn unblacklist(m: *Manager, text: []const u8) void {
        if (m.blockedIndex(text)) |i| _ = m.blacklist.orderedRemove(i);
    }
    fn fixedCount(m: *Manager) usize {
        var count: usize = 0;
        for (m.records.items) |r| if (r.fixed) {
            count += 1;
        };
        return count;
    }
    fn autoCount(m: *Manager) usize {
        var count: usize = 0;
        for (m.records.items) |r| if (r.automatic) {
            count += 1;
        };
        return count;
    }
    fn pruneInactiveRecordsLocked(m: *Manager) void {
        var i: usize = 0;
        while (i < m.records.items.len) {
            const entry = m.records.items[i];
            if (!entry.fixed and !entry.automatic and !entry.configured and !m.blacklisted(entry.peer.text())) {
                _ = m.records.orderedRemove(i);
            } else i += 1;
        }
    }
    fn syncLocked(m: *Manager) void {
        for (m.live.items) |p| m.syncPeerLocked(p);
    }
    fn syncPeerLocked(m: *Manager, p: *p2p.Peer) void {
        const r = m.findRecord(p.endpoint.text) orelse return;
        p.mutex.lock();
        defer p.mutex.unlock();
        if (p.wins > r.wins or p.last_win > r.last_win) {
            r.wins = @max(r.wins, p.wins);
            r.last_win = @max(r.last_win, p.last_win);
            m.history_dirty = true;
        }
    }
    fn saveLocked(m: *Manager) !void {
        m.syncLocked();
        try m.sanitizeCandidatesLocked();
        if (m.dirty or m.history_dirty) try m.saveStateLocked();
        if (m.address_dirty) m.saveAddressCacheLocked() catch |err| {
            if (!m.address_warned) rt.warn("peer candidate pool save failed", .{ .reason = @errorName(err) });
            m.address_warned = true;
        };
        m.healthy.store(true, .release);
        m.syncMirrorLocked();
    }
    fn saveStateLocked(m: *Manager) !void {
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var records = rt.List(AddressRecord).init(a);
        for (m.records.items) |*entry| if (entry.fixed or entry.automatic) {
            try records.append(.{ .peer = entry.peer.text(), .fixed = entry.fixed, .automatic = entry.automatic, .wins = entry.wins, .last_win = entry.last_win, .fixed_since = entry.fixed_since, .selected = entry.selected });
        };
        const blocked = try a.alloc([]const u8, m.blacklist.items.len);
        for (m.blacklist.items, blocked) |*entry, *peer| peer.* = entry.peer.text();
        const bytes = try rt.json(a, State{ .settings = m.settings, .records = records.items, .blacklist = blocked });
        try rt.atomicFile(m.address_path, bytes);
        m.dirty = false;
        m.history_dirty = false;
    }
    fn saveAddressCacheLocked(m: *Manager) !void {
        const peers = try rt.alloc.alloc([]const u8, m.candidates.items.len);
        defer rt.alloc.free(peers);
        for (m.candidates.items, peers) |*candidate, *peer| peer.* = candidate.peer.text();
        const bytes = try rt.json(rt.alloc, peers);
        defer rt.alloc.free(bytes);
        try rt.atomicFile(m.path, bytes);
        m.address_dirty = false;
        m.address_warned = false;
    }
    fn syncMirrorLocked(m: *Manager) void {
        m.writeMirrorLocked() catch |err| {
            if (!m.mirror_warned) rt.warn("peer mirror save failed", .{ .reason = @errorName(err) });
            m.mirror_warned = true;
            return;
        };
        m.mirror_warned = false;
    }
    fn writeMirrorLocked(m: *Manager) !void {
        var fixed: [128][]const u8 = undefined;
        var count: usize = 0;
        var changed = false;
        for (m.records.items) |*r| if (r.fixed) {
            fixed[count] = r.peer.text();
            if (count >= (m.mirrored_count orelse 0) or !std.mem.eql(u8, fixed[count], m.mirrored_fixed[count].text())) changed = true;
            count += 1;
        };
        if (!changed and m.mirrored_count == count) return;
        const mirror = try rt.json(rt.alloc, fixed[0..count]);
        defer rt.alloc.free(mirror);
        const existing = if (m.mirrored_count == null) rt.readFile(rt.alloc, m.mirror, 64 * 1024) catch null else null;
        defer if (existing) |bytes| rt.alloc.free(bytes);
        if (existing == null or !std.mem.eql(u8, existing.?, mirror)) try rt.atomicFile(m.mirror, mirror);
        for (fixed[0..count], m.mirrored_fixed[0..count]) |peer, *label| label.* = Label.init(peer);
        m.mirrored_count = count;
    }
    pub fn load(m: *Manager) !void {
        var had_v4_state = false;
        var discard_legacy_pool = false;
        const state_bytes = rt.readFileUnbounded(rt.alloc, m.address_path) catch |err| blk: {
            if (err != error.FileNotFound) return err;
            break :blk null;
        };
        if (state_bytes) |bytes| {
            defer rt.alloc.free(bytes);
            var root = rt.parse(rt.alloc, bytes) catch null;
            if (root) |*parsed| {
                defer parsed.deinit();
                const version = rt.get(parsed.value, "version");
                if (version == .integer and version.integer == 4) {
                    var state = std.json.parseFromSlice(State, rt.alloc, bytes, .{ .allocate = .alloc_always }) catch return error.InvalidPeerState;
                    defer state.deinit();
                    try m.loadStateV4(state.value);
                    had_v4_state = true;
                } else if (parsed.value != .array) return error.InvalidPeerState;
            } else return error.InvalidPeerState;
        }

        if (!had_v4_state) {
            const legacy_bytes = rt.readFileUnbounded(rt.alloc, m.path) catch |err| blk: {
                if (err != error.FileNotFound) return err;
                break :blk null;
            };
            if (legacy_bytes) |bytes| {
                defer rt.alloc.free(bytes);
                var root = rt.parse(rt.alloc, bytes) catch return error.InvalidPeerState;
                defer root.deinit();
                const version = rt.get(root.value, "version");
                if (version == .integer and (version.integer == 1 or version.integer == 2 or version.integer == 3)) {
                    try m.loadLegacyState(bytes, @intCast(version.integer));
                    discard_legacy_pool = true;
                } else if (version == .null and root.value == .object) {
                    const fixed = rt.get(root.value, "fixedPeers");
                    const old_fixed = if (fixed == .array) fixed else rt.get(root.value, "FixedPeers");
                    if (old_fixed == .array) {
                        if (old_fixed.array.items.len > 128) return error.InvalidPeerState;
                        for (old_fixed.array.items) |peer| try m.addRecord(rt.str(peer));
                        m.dirty = true;
                    } else try m.migrateMirror();
                    discard_legacy_pool = true;
                } else if (root.value != .array) return error.InvalidPeerState;
            } else try m.migrateMirror();
        }

        if (m.config.bitcoind.p2p_fast_peer) |text| {
            const peer = try m.parseSavedPeer(text);
            (try m.record(peer.text())).configured = true;
        }
        if (discard_legacy_pool) {
            m.candidates.clearRetainingCapacity();
            m.address_dirty = true;
        } else try m.loadCandidatePool();
        m.discovery_refill = false;
        m.updateRefillStateLocked();
        if (!had_v4_state) m.dirty = true;
    }
    fn loadStateV4(m: *Manager, state: State) !void {
        if (state.records.len > 257) return error.InvalidPeerState;
        try validateSettings(state.settings);
        var records = rt.List(Record).init(rt.alloc);
        defer records.deinit();
        var blacklist = rt.List(Blocked).init(rt.alloc);
        defer blacklist.deinit();
        var unique = std.AutoHashMap(Label, void).init(rt.alloc);
        defer unique.deinit();
        var fixed_count: usize = 0;
        var auto_count: usize = 0;
        for (state.records) |saved| {
            const peer = try m.parseSavedPeer(saved.peer);
            if ((try unique.getOrPut(peer)).found_existing or (saved.fixed and saved.automatic) or (!saved.fixed and !saved.automatic) or saved.last_win < 0 or saved.fixed_since < 0 or saved.selected < 0) return error.InvalidPeerState;
            if (saved.fixed) fixed_count += 1;
            if (saved.automatic) auto_count += 1;
            try records.append(.{ .peer = peer, .fixed = saved.fixed, .automatic = saved.automatic, .wins = saved.wins, .last_win = saved.last_win, .fixed_since = saved.fixed_since, .selected = saved.selected });
        }
        if (fixed_count > 128 or auto_count > 128) return error.InvalidPeerState;
        unique.clearRetainingCapacity();
        for (state.blacklist) |text| {
            const peer = try m.parseSavedPeer(text);
            if ((try unique.getOrPut(peer)).found_existing) return error.InvalidPeerState;
            try blacklist.append(.{ .peer = peer });
        }
        for (records.items) |*entry| if (unique.contains(entry.peer)) {
            entry.fixed = false;
            entry.automatic = false;
        };
        try m.records.ensureUnusedCapacity(records.items.len);
        try m.blacklist.ensureUnusedCapacity(blacklist.items.len);
        m.records.appendSliceAssumeCapacity(records.items);
        m.blacklist.appendSliceAssumeCapacity(blacklist.items);
        m.settings = state.settings;
    }
    fn parseSavedPeer(m: *Manager, text: []const u8) !Label {
        if (text.len == 0 or text.len > 256 or std.mem.indexOfScalar(u8, text, 0) != null) return error.InvalidPeerState;
        var peer = Label.init(text);
        try normalizeLabel(&peer, try m.config.chain());
        return peer;
    }
    fn loadLegacyState(m: *Manager, bytes: []const u8, version: u32) !void {
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const options: std.json.ParseOptions = .{ .allocate = .alloc_always };
        const old = if (version != 1)
            std.json.parseFromSliceLeaky(LoadedState(Blocked), a, bytes, options) catch return error.InvalidPeerState
        else blk: {
            const v1 = std.json.parseFromSliceLeaky(LoadedState(Label), a, bytes, options) catch return error.InvalidPeerState;
            const blacklist = try a.alloc(Blocked, v1.blacklist.len);
            for (v1.blacklist, blacklist) |peer, *item| item.* = .{ .peer = peer };
            break :blk LoadedState(Blocked){ .version = 1, .settings = v1.settings, .records = v1.records, .blacklist = blacklist, .candidates = v1.candidates };
        };
        if (old.records.len > max_candidates or old.candidates.len > max_candidates) return error.InvalidPeerState;
        var records = rt.List(AddressRecord).init(a);
        var unique = std.AutoHashMap(Label, void).init(a);
        for (old.records) |saved| {
            var peer = saved.peer;
            try normalizeLabel(&peer, try m.config.chain());
            if ((try unique.getOrPut(peer)).found_existing or (saved.fixed and saved.automatic) or saved.last_win < 0 or saved.fixed_since < 0 or saved.selected < 0) return error.InvalidPeerState;
            if (saved.fixed or saved.automatic) try records.append(.{ .peer = try a.dupe(u8, peer.text()), .fixed = saved.fixed, .automatic = saved.automatic, .wins = saved.wins, .last_win = saved.last_win, .fixed_since = saved.fixed_since, .selected = saved.selected });
        }
        const blocked = try a.alloc([]const u8, old.blacklist.len);
        for (old.blacklist, blocked) |entry, *text| {
            var peer = entry.peer;
            try normalizeLabel(&peer, try m.config.chain());
            if ((entry.blockedMs orelse 0) < 0) return error.InvalidPeerState;
            text.* = try a.dupe(u8, peer.text());
        }
        try m.loadStateV4(.{ .settings = old.settings, .records = records.items, .blacklist = blocked });
        // Preserve reasons for this session; compact snapshots store addresses only.
        for (old.blacklist, m.blacklist.items) |entry, *item| {
            item.reason = entry.reason;
            item.blockedMs = entry.blockedMs;
        }
        m.dirty = true;
        m.address_dirty = true;
    }
    fn loadCandidatePool(m: *Manager) !void {
        const bytes = rt.readFileUnbounded(rt.alloc, m.path) catch |err| {
            if (err == error.FileNotFound) {
                m.address_dirty = true;
                return;
            }
            return err;
        };
        defer rt.alloc.free(bytes);
        var parsed = std.json.parseFromSlice([]const []const u8, rt.alloc, bytes, .{ .allocate = .alloc_always }) catch |err| {
            if (err == error.OutOfMemory) return err;
            rt.warn("peer candidate pool ignored", .{ .reason = @errorName(err) });
            m.address_dirty = true;
            return;
        };
        defer parsed.deinit();
        const now = rt.now();
        var known = std.AutoHashMap(Label, void).init(rt.alloc);
        defer known.deinit();
        try known.ensureTotalCapacity(max_candidates);
        try m.candidates.ensureTotalCapacity(max_candidates);
        for (parsed.value) |text| {
            const peer = m.parseSavedPeer(text) catch |err| {
                if (err == error.OutOfMemory) return err;
                m.address_dirty = true;
                continue;
            };
            var candidate: p2p.Candidate = .{ .peer = peer, .time_ms = now };
            m.normalizeCandidate(&candidate) catch |err| {
                if (err == error.OutOfMemory) return err;
                m.address_dirty = true;
                continue;
            };
            if (m.candidates.items.len == max_candidates or m.candidateExcluded(&candidate.peer) or known.contains(candidate.peer)) {
                m.address_dirty = true;
                continue;
            }
            known.putAssumeCapacity(candidate.peer, {});
            m.candidates.appendAssumeCapacity(candidate);
            if (!std.mem.eql(u8, text, candidate.peer.text())) m.address_dirty = true;
        }
    }
    fn normalizeCandidate(m: *Manager, candidate: *p2p.Candidate) !void {
        if (candidate.peer.len == 0 or candidate.peer.len > candidate.peer.data.len or candidate.time_ms < 0) return error.InvalidPeerState;
        const chain = try m.config.chain();
        const endpoint = p2p.Endpoint.parse(candidate.peer.text(), chain) catch |err| {
            if (err == error.OutOfMemory) return err;
            return error.InvalidPeerState;
        };
        defer endpoint.deinit();
        const ip = std.Io.net.IpAddress.parse(endpoint.host, endpoint.port) catch return error.InvalidPeerState;
        const in_scope = if (m.config.p2p.regtest_discovery) p2p.loopbackIp(ip) else p2p.publicIp(ip);
        if (!in_scope) return error.InvalidPeerState;
        candidate.peer = Label.init(endpoint.text);
    }
    fn addRecord(m: *Manager, text: []const u8) !void {
        const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
        defer endpoint.deinit();
        const r = try m.record(endpoint.text);
        r.fixed = true;
        r.automatic = false;
        if (r.fixed_since == 0) r.fixed_since = rt.now();
    }
    fn migrateMirror(m: *Manager) !void {
        const bytes = rt.readFileUnbounded(rt.alloc, m.mirror) catch |err| {
            if (err == error.FileNotFound) return;
            return err;
        };
        defer rt.alloc.free(bytes);
        var value = try rt.parse(rt.alloc, bytes);
        defer value.deinit();
        if (value.value != .array or value.value.array.items.len > 128) return error.InvalidPeerState;
        for (value.value.array.items) |item| try m.addRecord(rt.str(item));
    }
    pub fn start(m: *Manager) !void {
        try m.load();
        if (m.config.bitcoind.p2p_fast_peer) |text| {
            const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
            defer endpoint.deinit();
            (try m.record(endpoint.text)).configured = true;
        }
        errdefer m.stop();
        try m.tickLocked();
        if (m.config.p2p.enabled) {
            rt.log("p2p manager started", .{ .fixed = m.fixedCount(), .automatic = m.autoCount(), .configured = m.config.bitcoind.p2p_fast_peer != null, .discovery = m.available() and m.settings.enabled });
            m.thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, loop, .{m});
            m.discovery_thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, discoveryLoop, .{m});
            m.probe_thread = try std.Thread.spawn(.{ .stack_size = 512 * 1024 }, probeLoop, .{m});
        }
    }
    pub fn stop(m: *Manager) void {
        m.stopped.store(true, .release);
        m.gate.lock();
        for (m.live.items) |p| p.stop();
        for (m.discovery_active) |active| if (active) |p| p.stop();
        m.discovery_wake.signal(rt.io);
        m.gate.unlock();
        if (m.thread) |thread| {
            thread.join();
            m.thread = null;
        }
        if (m.discovery_thread) |thread| {
            thread.join();
            m.discovery_thread = null;
        }
        if (m.probe_thread) |thread| {
            thread.join();
            m.probe_thread = null;
        }
        for (m.live.items) |p| p.join();
        for (m.retiring.items) |p| {
            p.join();
            m.syncPeerLocked(p);
            destroyPeer(p);
        }
        m.retiring.clearRetainingCapacity();
        m.syncLocked();
        if (m.dirty or m.history_dirty or m.address_dirty) m.saveLocked() catch |err| rt.warn("peer state save failed", .{ .reason = @errorName(err) });
    }
    pub fn snapshots(m: *Manager, a: std.mem.Allocator) ![]p2p.Snapshot {
        m.gate.lock();
        defer m.gate.unlock();
        return m.snapshotsLocked(a);
    }
    fn snapshotsLocked(m: *Manager, a: std.mem.Allocator) ![]p2p.Snapshot {
        const out = try a.alloc(p2p.Snapshot, m.live.items.len);
        for (m.live.items, 0..) |p, i| out[i] = try p.snapshot(a);
        std.mem.sort(p2p.Snapshot, out, {}, struct {
            fn less(_: void, x: p2p.Snapshot, y: p2p.Snapshot) bool {
                if (x.fastBlockCount != y.fastBlockCount) return x.fastBlockCount > y.fastBlockCount;
                if (x.lastFastBlockMs != y.lastFastBlockMs) return x.lastFastBlockMs > y.lastFastBlockMs;
                return std.mem.order(u8, x.peer, y.peer) == .lt;
            }
        }.less);
        for (out, 0..) |*p, i| p.fastRank = if (p.fastBlockCount > 0) i + 1 else 0;
        return out;
    }
    pub fn publicStatus(m: *Manager) struct { enabled: bool, healthy: bool, connectedPeers: usize, totalPeers: usize } {
        m.gate.lock();
        defer m.gate.unlock();
        return .{ .enabled = m.config.p2p.enabled, .healthy = m.healthy.load(.acquire), .connectedPeers = m.connectedLocked(false), .totalPeers = m.live.items.len };
    }
    fn connectedLocked(m: *Manager, automatic_only: bool) usize {
        var active: usize = 0;
        for (m.live.items) |p| {
            p.mutex.lock();
            if ((!automatic_only or p.automatic) and std.mem.eql(u8, p.state.text(), "ready")) active += 1;
            p.mutex.unlock();
        }
        return active;
    }
    pub fn status(m: *Manager, a: std.mem.Allocator) !Status {
        m.gate.lock();
        defer m.gate.unlock();
        return m.statusLocked(a);
    }
    pub fn overview(m: *Manager, a: std.mem.Allocator) !struct { peers: []p2p.Snapshot, auto: Status, activity: []@import("activity.zig").EventDto } {
        m.gate.lock();
        const peer_status = blk: {
            defer m.gate.unlock();
            break :blk .{ try m.snapshotsLocked(a), try m.statusLocked(a) };
        };
        return .{ .peers = peer_status[0], .auto = peer_status[1], .activity = try m.engine.activity.snapshot(a, .management, 64) };
    }
    fn statusLocked(m: *Manager, a: std.mem.Allocator) !Status {
        const sample = try a.alloc([]const u8, @min(32, m.blacklist.items.len));
        for (sample, 0..) |*s, i| s.* = try a.dupe(u8, m.blacklist.items[i].peer.text());
        const discovery = try m.discoveryLocked(a);
        return .{ .settings = m.settings, .available = m.available(), .activePeers = m.connectedLocked(false), .blacklistedPeers = m.blacklist.items.len, .blacklistedPeerSample = sample, .candidatePeers = m.candidates.items.len, .lastDiscoveryMs = m.last_discovery, .lastError = if (m.last_error.len != 0) try a.dupe(u8, m.last_error.text()) else discovery.lastError, .discovery = discovery };
    }
    fn discoveryLocked(m: *Manager, a: std.mem.Allocator) !Discovery {
        return .{
            .state = if (!m.available() or !m.settings.enabled) .disabled else if (m.discovery_running) .running else if (m.discovery_requested or m.discovery_refill) .queued else if (m.candidates.items.len >= max_candidates) .paused else .idle,
            .startedMs = m.discovery_started_ms,
            .completedMs = m.discovery_completed_ms,
            .candidatesAdded = m.discovery_added,
            .lastError = try a.dupe(u8, m.discovery_error.text()),
        };
    }
    pub fn requestDiscovery(m: *Manager, a: std.mem.Allocator) !Discovery {
        m.gate.lock();
        defer m.gate.unlock();
        if (!m.available() or !m.settings.enabled or m.stopped.load(.acquire)) return error.DiscoveryUnavailable;
        if (m.candidates.items.len >= max_candidates and !m.discovery_running and !m.discovery_requested) return m.discoveryLocked(a);
        if (m.discovery_running or m.discovery_requested) return m.discoveryLocked(a);
        m.discovery_requested = true;
        m.discovery_manual = true;
        m.discovery_cooldowns.clearRetainingCapacity();
        m.discovery_wake.signal(rt.io);
        return m.discoveryLocked(a);
    }
    pub fn blockedPage(m: *Manager, a: std.mem.Allocator, page: Page) !struct { items: []BlockedRow, total: usize } {
        m.gate.lock();
        defer m.gate.unlock();
        var items = rt.List(BlockedRow).init(a);
        var total: usize = 0;
        var i = m.blacklist.items.len;
        while (i > 0) {
            i -= 1;
            const entry = &m.blacklist.items[i];
            if (std.ascii.findIgnoreCase(entry.peer.text(), page.search) == null) continue;
            if (total >= page.offset and items.items.len < page.limit) try items.append(.{ .peer = try a.dupe(u8, entry.peer.text()), .reason = entry.reason, .blockedMs = entry.blockedMs });
            total += 1;
        }
        return .{ .items = items.items, .total = total };
    }
    pub fn candidatePage(m: *Manager, a: std.mem.Allocator, page: Page) !struct { items: []CandidateRow, total: usize } {
        m.gate.lock();
        defer m.gate.unlock();
        var items = rt.List(CandidateRow).init(a);
        var total: usize = 0;
        for (m.candidates.items) |*entry| {
            const peer = entry.peer.text();
            if (std.ascii.findIgnoreCase(peer, page.search) == null) continue;
            if (total >= page.offset and items.items.len < page.limit) {
                const r = m.findRecord(peer) orelse &Record{ .peer = .{} };
                const state: @FieldType(CandidateRow, "state") = if (r.configured) .configured else if (r.fixed) .fixed else if (m.blacklisted(peer)) .blocked else if (r.automatic and m.settings.enabled) .automatic else if (!m.settings.enableIpv6 and std.mem.startsWith(u8, peer, "[")) .ipv6_disabled else .eligible;
                try items.append(.{ .peer = try a.dupe(u8, peer), .lastSeenMs = entry.time_ms, .state = state });
            }
            total += 1;
        }
        return .{ .items = items.items, .total = total };
    }
    fn exportLocked(m: *Manager, a: std.mem.Allocator) ![][]const u8 {
        var out = rt.List([]const u8).init(a);
        errdefer out.deinit();
        for (m.records.items) |r| if (r.fixed) try out.append(try a.dupe(u8, r.peer.text()));
        return out.toOwnedSlice();
    }
    pub fn exportPeers(m: *Manager, a: std.mem.Allocator) ![][]const u8 {
        m.gate.lock();
        defer m.gate.unlock();
        return m.exportLocked(a);
    }
    pub fn add(m: *Manager, text: []const u8) !void {
        const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
        defer endpoint.deinit();
        m.gate.lock();
        defer m.gate.unlock();
        if (m.findRecord(endpoint.text)) |r| if (r.fixed or r.configured) return;
        if (m.fixedCount() >= 128) return error.FixedPeerLimit;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        errdefer backup.restore(m);
        const r = try m.record(endpoint.text);
        r.fixed = true;
        r.automatic = false;
        r.fixed_since = rt.now();
        m.unblacklist(endpoint.text);
        _ = m.removeCandidate(endpoint.text);
        try m.commitPeerChangesLocked();
    }
    pub fn remove(m: *Manager, text: []const u8) !bool {
        const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
        defer endpoint.deinit();
        m.gate.lock();
        defer m.gate.unlock();
        const r = m.findRecord(endpoint.text) orelse return false;
        if (r.configured) return error.ConfiguredPeerCannotBeRemoved;
        if (!r.fixed and !r.automatic) return false;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        errdefer backup.restore(m);
        r.fixed = false;
        r.automatic = false;
        try m.blacklistPeer(endpoint.text, .removed, rt.now());
        try m.commitPeerChangesLocked();
        return true;
    }
    pub fn importCounted(m: *Manager, values: []const []const u8) !ImportResult {
        if (values.len > 4096) return error.InvalidPeerImport;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const normalized = try a.alloc([]const u8, values.len);
        for (values, 0..) |text, i| {
            const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
            defer endpoint.deinit();
            normalized[i] = try a.dupe(u8, endpoint.text);
        }
        m.gate.lock();
        defer m.gate.unlock();
        const backup = try Backup.capture(m, a);
        errdefer backup.restore(m);
        var result: ImportResult = .{};
        var seen = std.StringHashMap(void).init(a);
        for (normalized) |text| {
            if ((try seen.getOrPut(text)).found_existing) {
                result.skippedDuplicate += 1;
                continue;
            }
            if (m.findRecord(text)) |r| {
                if (r.fixed or r.configured) {
                    result.skippedExisting += 1;
                    continue;
                }
            }
            if (m.fixedCount() >= 128) return error.FixedPeerLimit;
            try m.addRecord(text);
            m.unblacklist(text);
            _ = m.removeCandidate(text);
            result.added += 1;
        }
        if (result.added > 0) try m.commitPeerChangesLocked();
        return result;
    }
    fn commitPeerChangesLocked(m: *Manager) !void {
        m.dirty = true;
        try m.saveLocked();
        m.applyRuntimeLocked();
    }
    pub fn update(m: *Manager, patch: SettingsPatch) !void {
        m.gate.lock();
        defer m.gate.unlock();
        const old = m.settings;
        const settings: Settings = .{
            .enabled = patch.enabled orelse old.enabled,
            .targetPeers = patch.targetPeers orelse old.targetPeers,
            .inactiveHours = patch.inactiveHours orelse old.inactiveHours,
            .enableIpv6 = patch.enableIpv6 orelse old.enableIpv6,
            .fixedInactiveHours = patch.fixedInactiveHours orelse old.fixedInactiveHours,
        };
        try validateSettings(settings);
        if (std.meta.eql(settings, old)) return;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        m.settings = settings;
        m.dirty = true;
        m.saveLocked() catch |err| {
            backup.restore(m);
            return err;
        };
        if (!settings.enabled and old.enabled) {
            m.discovery_requested = false;
            m.discovery_manual = false;
            m.discovery_refill = false;
            m.discovery_generation +%= 1;
            for (m.discovery_active) |active| if (active) |p| p.stop();
            m.discovery_wake.signal(rt.io);
        } else if (settings.enabled and (!old.enabled or settings.targetPeers != old.targetPeers or (settings.enableIpv6 and !old.enableIpv6))) {
            if (!old.enabled) m.discovery_cooldowns.clearRetainingCapacity();
            m.discovery_refill = m.candidates.items.len < m.refillThreshold();
            m.discovery_wake.signal(rt.io);
        }
        m.tickLocked() catch |err| m.reportStorageError(err);
    }
    pub fn clearBlacklist(m: *Manager, text: ?[]const u8) !bool {
        const endpoint = if (text) |peer| try p2p.Endpoint.parse(peer, try m.config.chain()) else null;
        defer if (endpoint) |peer| peer.deinit();
        m.gate.lock();
        defer m.gate.unlock();
        const index = if (endpoint) |peer| m.blockedIndex(peer.text) orelse return false else null;
        if (m.blacklist.items.len == 0) return false;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        errdefer backup.restore(m);
        if (index) |i| {
            _ = m.blacklist.orderedRemove(i);
        } else m.blacklist.clearRetainingCapacity();
        // Clearing a block makes an inactive address discoverable again.
        m.pruneInactiveRecordsLocked();
        m.dirty = true;
        try m.saveLocked();
        return true;
    }
    pub fn probe(m: *Manager, text: []const u8) !f64 {
        const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
        defer endpoint.deinit();
        const slot = blk: {
            m.gate.lock();
            defer m.gate.unlock();
            break :blk try m.reserveProbeLocked(endpoint.text);
        };
        return m.measureProbe(slot, endpoint);
    }
    fn findLive(m: *Manager, text: []const u8) ?*p2p.Peer {
        for (m.live.items) |p| if (std.mem.eql(u8, p.endpoint.text, text)) return p;
        return null;
    }
    fn reserveProbeLocked(m: *Manager, text: []const u8) !usize {
        if (m.stopped.load(.acquire) or rt.stopping.load(.acquire)) return error.Canceled;
        var available_slot: ?usize = null;
        for (m.probes, 0..) |reservation, i| {
            if (std.mem.eql(u8, reservation.peer.text(), text)) return error.ProbeInProgress;
            if (reservation.peer.len == 0) available_slot = i;
        }
        const slot = available_slot orelse return error.ProbeCapacity;
        var instance: u64 = 0;
        if (m.findLive(text)) |p| {
            instance = p.instance;
            p.mutex.lock();
            p.probing = true;
            p.probe_attempted = true;
            p.mutex.unlock();
        }
        m.probes[slot] = .{ .peer = Label.init(text), .instance = instance };
        return slot;
    }
    fn measureProbe(m: *Manager, slot: usize, endpoint: p2p.Endpoint) !f64 {
        var best: f64 = std.math.inf(f64);
        var samples: u32 = 0;
        for (0..5) |_| {
            if (m.stopped.load(.acquire) or rt.stopping.load(.acquire)) break;
            const started = std.Io.Timestamp.now(rt.io, .awake).nanoseconds;
            const stream = rt.connectBounded(endpoint.host, endpoint.port, 3000) catch continue;
            const elapsed: f64 = @floatFromInt(std.Io.Timestamp.now(rt.io, .awake).nanoseconds - started);
            best = @min(best, elapsed / 1_000_000.0);
            samples += 1;
            rt.close(stream);
        }
        m.gate.lock();
        m.finishProbeLocked(slot, best, samples);
        m.gate.unlock();
        if (samples == 0) return error.PeerUnreachable;
        return best;
    }
    fn finishProbeLocked(m: *Manager, slot: usize, best: f64, samples: u32) void {
        const probe_job = m.probes[slot];
        m.probes[slot] = .{};
        const p = m.findLive(probe_job.peer.text()) orelse return;
        if (p.instance != probe_job.instance) return;
        p.mutex.lock();
        defer p.mutex.unlock();
        p.probing = false;
        p.latency = if (samples > 0) best else null;
        p.ping_samples = samples;
        p.last_probe = rt.now();
        p.probe_error = Label.init(if (samples > 0) "" else "PeerUnreachable");
    }
    fn probeLoop(m: *Manager) void {
        while (!m.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            var target: ?struct { slot: usize, peer: Label } = null;
            m.gate.lock();
            for (m.live.items) |p| {
                p.mutex.lock();
                const wanted = !p.probe_attempted and std.mem.eql(u8, p.state.text(), "ready");
                p.mutex.unlock();
                if (!wanted) continue;
                const slot = m.reserveProbeLocked(p.endpoint.text) catch continue;
                target = .{ .slot = slot, .peer = Label.init(p.endpoint.text) };
                break;
            }
            m.gate.unlock();
            if (target) |work| {
                const endpoint = p2p.Endpoint.parse(work.peer.text(), m.config.chain() catch unreachable) catch {
                    m.gate.lock();
                    m.finishProbeLocked(work.slot, 0, 0);
                    m.gate.unlock();
                    continue;
                };
                defer endpoint.deinit();
                _ = m.measureProbe(work.slot, endpoint) catch {};
            } else rt.sleep(100);
        }
    }
    fn reconcileLocked(m: *Manager) !void {
        var i: usize = 0;
        while (i < m.live.items.len) {
            const p = m.live.items[i];
            const r = m.findRecord(p.endpoint.text);
            if (r == null or !m.wantsConnection(r.?.*)) {
                try m.retiring.ensureUnusedCapacity(1);
                p.stop();
                m.retiring.appendAssumeCapacity(p);
                _ = m.live.orderedRemove(i);
            } else {
                p.mutex.lock();
                p.fixed = r.?.fixed;
                p.automatic = r.?.automatic;
                p.configured = r.?.configured;
                p.fixed_since = r.?.fixed_since;
                p.selected_ms = r.?.selected;
                p.mutex.unlock();
                i += 1;
            }
        }
        if (!m.config.p2p.enabled or m.stopped.load(.acquire)) return;
        for (m.records.items) |r| {
            if (!m.wantsConnection(r) or m.findLive(r.peer.text()) != null) continue;
            var exists = false;
            for (m.retiring.items) |p| if (std.mem.eql(u8, p.endpoint.text, r.peer.text())) {
                exists = true;
                break;
            };
            if (exists) continue;
            if (m.live.items.len + m.retiring.items.len >= 257) break;
            const endpoint = try p2p.Endpoint.parse(r.peer.text(), try m.config.chain());
            errdefer endpoint.deinit();
            const p = try rt.alloc.create(p2p.Peer);
            errdefer rt.alloc.destroy(p);
            p.* = p2p.Peer.init(endpoint, try m.config.chain(), m.engine);
            p.configured = r.configured;
            p.fixed = r.fixed;
            p.automatic = r.automatic;
            p.wins = r.wins;
            p.last_win = r.last_win;
            p.fixed_since = r.fixed_since;
            p.selected_ms = r.selected;
            m.next_instance +%= 1;
            p.instance = m.next_instance;
            try m.live.ensureUnusedCapacity(1);
            try p.start();
            m.live.appendAssumeCapacity(p);
        }
    }
    fn wantsConnection(m: *Manager, r: Record) bool {
        return m.config.p2p.enabled and (r.fixed or r.configured or (r.automatic and m.available() and m.settings.enabled));
    }
    fn destroyPeer(p: *p2p.Peer) void {
        p.join();
        p.deinit();
        rt.alloc.destroy(p);
    }
    fn applyRuntimeLocked(m: *Manager) void {
        m.reconcileLocked() catch |err| {
            m.last_error = Label.init(@errorName(err));
            rt.debugLog("p2p runtime reconciliation deferred", .{ .reason = @errorName(err) });
            return;
        };
        if (m.healthy.load(.acquire)) m.last_error = .{};
    }
    fn tickLocked(m: *Manager) !void {
        m.syncLocked();
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        m.policyLocked(rt.now(), m.available() and m.settings.enabled) catch |err| {
            backup.restore(m);
            return err;
        };
        if (m.dirty or m.history_dirty or m.address_dirty) {
            m.saveLocked() catch |err| {
                backup.restore(m);
                return err;
            };
        }
        m.applyRuntimeLocked();
    }
    fn policyLocked(m: *Manager, now: i64, select_auto: bool) !void {
        var fixed_count = m.fixedCount();
        const monotonic_now = rt.mono();
        for (m.records.items) |*r| {
            if (!r.configured and (r.fixed or r.automatic)) {
                const expired = if (m.findLive(r.peer.text())) |p| p.retryExpired(monotonic_now) else false;
                if (expired) {
                    if (r.fixed) fixed_count -= 1;
                    r.fixed = false;
                    r.automatic = false;
                    try m.blacklistPeer(r.peer.text(), .retry_expired, now);
                    m.dirty = true;
                    continue;
                }
            }
            if (r.automatic and r.wins > 0 and fixed_count < 128) {
                r.automatic = false;
                r.fixed = true;
                r.fixed_since = now;
                m.dirty = true;
                fixed_count += 1;
            }
            if (r.fixed and !r.configured and now - @max(r.fixed_since, r.last_win) >= @as(i64, m.settings.fixedInactiveHours) * 3600000) {
                r.fixed = false;
                try m.blacklistPeer(r.peer.text(), .fixed_inactive, now);
                m.dirty = true;
                fixed_count -= 1;
            }
            if (r.automatic and now - @max(r.selected, r.last_win) >= @as(i64, m.settings.inactiveHours) * 3600000) {
                r.automatic = false;
                try m.blacklistPeer(r.peer.text(), .auto_inactive, now);
                m.dirty = true;
            }
        }
        for (m.records.items) |*r| if (r.automatic) {
            const ipv6 = std.mem.startsWith(u8, r.peer.text(), "[");
            if (!m.settings.enableIpv6 and ipv6) {
                r.automatic = false;
                m.dirty = true;
            }
        };
        var auto_count = m.autoCount();
        if (auto_count > m.settings.targetPeers) {
            try m.trimAutomatic();
            auto_count = m.settings.targetPeers;
        }
        m.pruneInactiveRecordsLocked();
        if (select_auto and auto_count < m.settings.targetPeers and m.candidates.items.len > 0) try m.fillAutomatic(now, auto_count);
    }
    fn trimAutomatic(m: *Manager) !void {
        const Choice = struct { record: *Record, ready: bool, latency: f64 };
        var choices = rt.List(Choice).init(rt.alloc);
        defer choices.deinit();
        for (m.records.items) |*r| {
            if (!r.automatic) continue;
            var item: Choice = .{ .record = r, .ready = false, .latency = std.math.inf(f64) };
            if (m.findLive(r.peer.text())) |p| {
                p.mutex.lock();
                item.ready = std.mem.eql(u8, p.state.text(), "ready");
                item.latency = p.latency orelse p.connection_latency orelse std.math.inf(f64);
                p.mutex.unlock();
            }
            try choices.append(item);
        }
        std.mem.sort(Choice, choices.items, {}, struct {
            fn less(_: void, x: Choice, y: Choice) bool {
                if (x.record.wins != y.record.wins) return x.record.wins > y.record.wins;
                if (x.record.last_win != y.record.last_win) return x.record.last_win > y.record.last_win;
                if (x.ready != y.ready) return x.ready;
                if (x.latency != y.latency) return x.latency < y.latency;
                if (x.record.selected != y.record.selected) return x.record.selected < y.record.selected;
                return std.mem.order(u8, x.record.peer.text(), y.record.peer.text()) == .lt;
            }
        }.less);
        for (choices.items[m.settings.targetPeers..]) |item| item.record.automatic = false;
        m.dirty = true;
    }
    fn fillAutomatic(m: *Manager, now: i64, selected: usize) !void {
        try m.sanitizeCandidatesLocked();
        const count = @min(m.candidates.items.len, m.settings.targetPeers - selected);
        // Queue order is local first discovery order, independent of remote timestamps.
        for (m.candidates.items[0..count]) |candidate| {
            const r = try m.record(candidate.peer.text());
            r.automatic = true;
            r.selected = now;
            m.dirty = true;
        }
        if (count > 0) {
            const remaining = m.candidates.items[count..];
            std.mem.copyForwards(p2p.Candidate, m.candidates.items[0..remaining.len], remaining);
            m.candidates.shrinkRetainingCapacity(remaining.len);
            m.address_dirty = true;
            m.updateRefillStateLocked();
        }
    }
    fn loop(m: *Manager) void {
        var next_checkpoint = rt.mono() + 10_000;
        while (!m.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            var completed: [257]*p2p.Peer = undefined;
            var count: usize = 0;
            m.gate.lock();
            var i: usize = 0;
            while (i < m.retiring.items.len) {
                const peer = m.retiring.items[i];
                if (peer.finished.load(.acquire)) {
                    m.syncPeerLocked(peer);
                    completed[count] = m.retiring.swapRemove(i);
                    count += 1;
                } else i += 1;
            }
            const now = rt.mono();
            if (m.healthy.load(.acquire) or now >= next_checkpoint) m.tickLocked() catch |err| m.reportStorageError(err);
            if (now >= next_checkpoint) {
                if (m.dirty or m.history_dirty or m.address_dirty or !m.healthy.load(.acquire)) {
                    m.saveLocked() catch |err| m.reportStorageError(err);
                } else if (m.mirror_warned) m.syncMirrorLocked();
                next_checkpoint = now + 10_000;
            }
            m.logAvailability(now);
            m.gate.unlock();
            for (completed[0..count]) |peer| destroyPeer(peer);
            for (0..10) |_| {
                if (m.stopped.load(.acquire) or rt.stopping.load(.acquire)) break;
                rt.sleep(100);
            }
        }
    }
    fn reportStorageError(m: *Manager, err: anyerror) void {
        if (m.healthy.swap(false, .acq_rel)) rt.warn("p2p state update failed", .{ .reason = @errorName(err) });
        m.last_error = Label.init(@errorName(err));
    }
    fn logAvailability(m: *Manager, now: i64) void {
        if (m.live.items.len == 0 or m.connectedLocked(false) > 0) {
            if (m.offline_warned and m.live.items.len > 0) rt.log("p2p connections restored", .{ .total = m.live.items.len });
            m.first_offline_mono = null;
            m.offline_warned = false;
            return;
        }
        if (m.first_offline_mono == null) m.first_offline_mono = now;
        if (!m.offline_warned and now - m.first_offline_mono.? >= peer_loss_window_ms) {
            rt.warn("p2p listeners offline", .{ .total = m.live.items.len });
            m.offline_warned = true;
        }
    }
    fn discoveryLoop(m: *Manager) void {
        var round: usize = 0;
        var next_start: i64 = rt.mono();
        m.gate.lock();
        defer m.gate.unlock();
        while (!m.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            if (!m.available() or !m.settings.enabled) {
                m.discovery_wake.waitUncancelable(rt.io, &m.gate.inner);
                continue;
            }
            if (m.candidates.items.len >= max_candidates) m.discovery_refill = false;
            const automatic_due = m.discovery_refill and m.candidates.items.len < max_candidates;
            if (!m.discovery_requested and !automatic_due) {
                m.discovery_wake.waitUncancelable(rt.io, &m.gate.inner);
                continue;
            }
            const manual = m.discovery_manual;
            const remaining = next_start - rt.mono();
            if (!manual and remaining > 0) {
                m.discovery_wake.waitTimeout(rt.io, &m.gate.inner, rt.timeout(remaining)) catch {};
                continue;
            }
            var sources = m.discoverySourcesLocked(round, false) catch |err| {
                m.discovery_error = Label.init(@errorName(err));
                rt.debugLog("p2p discovery source selection failed", .{ .reason = @errorName(err) });
                m.discovery_requested = false;
                m.discovery_manual = false;
                next_start = rt.mono() + discovery_interval_ms;
                continue;
            };
            if (sources.len == 0 and !m.config.p2p.regtest_discovery) {
                sources = m.discoverySourcesLocked(round, true) catch |err| {
                    m.discovery_error = Label.init(@errorName(err));
                    rt.debugLog("p2p DNS source selection failed", .{ .reason = @errorName(err) });
                    m.discovery_requested = false;
                    m.discovery_manual = false;
                    next_start = rt.mono() + discovery_interval_ms;
                    continue;
                };
            }
            if (sources.len == 0) {
                m.discovery_requested = false;
                m.discovery_manual = false;
                next_start = rt.mono() + discovery_interval_ms;
                continue;
            }
            const generation = m.discovery_generation;
            m.discovery_requested = false;
            m.discovery_manual = false;
            m.discovery_running = true;
            m.discovery_started_ms = rt.now();
            next_start = rt.mono() + discovery_interval_ms;
            round +%= 1;
            m.discovery_error = .{};
            m.discovery_added = 0;
            m.gate.unlock();

            var outcome = runDiscoverySources(m, sources, generation);
            m.gate.lock();
            if (generation != m.discovery_generation or m.stopped.load(.acquire)) {
                m.discovery_running = false;
                continue;
            }

            if (!manual and !outcome.found and !m.config.p2p.regtest_discovery and m.candidates.items.len < max_candidates) {
                const fallback = m.discoverySourcesLocked(round, true) catch |err| blk: {
                    outcome.last_error = Label.init(@errorName(err));
                    break :blk DiscoveryBatch{};
                };
                if (fallback.len > 0) {
                    m.gate.unlock();
                    const fallback_outcome = runDiscoverySources(m, fallback, generation);
                    m.gate.lock();
                    outcome.found = outcome.found or fallback_outcome.found;
                    outcome.added += fallback_outcome.added;
                    if (fallback_outcome.last_error.len > 0) outcome.last_error = fallback_outcome.last_error;
                }
            }
            if (generation != m.discovery_generation or m.stopped.load(.acquire)) {
                m.discovery_running = false;
                continue;
            }
            m.discovery_running = false;
            m.updateRefillStateLocked();
            m.discovery_completed_ms = rt.now();
            m.discovery_added = outcome.added;
            m.discovery_error = if (outcome.found) .{} else outcome.last_error;
            m.last_discovery = m.discovery_completed_ms;
            rt.debugLog("p2p discovery complete", .{ .added = m.discovery_added, .candidates = m.candidates.items.len, .sources = sources.len, .found = outcome.found });
        }
    }
    fn discoverySourcesLocked(m: *Manager, round: usize, dns_fallback: bool) !DiscoveryBatch {
        var expired = rt.List(Label).init(rt.alloc);
        defer expired.deinit();
        const now = rt.mono();
        var cooldowns = m.discovery_cooldowns.iterator();
        while (cooldowns.next()) |entry| if (entry.value_ptr.* <= now) try expired.append(entry.key_ptr.*);
        for (expired.items) |peer| _ = m.discovery_cooldowns.remove(peer);

        if (m.config.p2p.regtest_discovery) {
            var local: DiscoveryBatch = .{};
            const configured = m.config.p2p.discovery_seeds;
            for (0..@min(configured.len, max_discovery_sources)) |offset| {
                try m.appendDiscoverySourceLocked(&local, configured[(round + offset) % configured.len]);
            }
            return local;
        }

        if (dns_fallback) {
            var fallback: DiscoveryBatch = .{};
            const configured = if (m.config.p2p.discovery_seeds.len > 0) m.config.p2p.discovery_seeds else &seeds;
            for (0..@min(configured.len, discovery_parallelism)) |offset| {
                try m.appendDiscoverySourceLocked(&fallback, configured[(round * discovery_parallelism + offset) % configured.len]);
            }
            return fallback;
        }

        var known: DiscoveryBatch = .{};
        var learned: DiscoveryBatch = .{};
        for (m.config.p2p.discovery_seeds) |source| try m.appendDiscoverySourceLocked(&known, source);
        for (m.records.items) |entry| {
            if (entry.fixed or entry.automatic or entry.configured) try m.appendDiscoverySourceLocked(&known, entry.peer.text());
        }
        for (m.live.items) |peer| try m.appendDiscoverySourceLocked(&known, peer.endpoint.text);

        if (m.candidates.items.len > 0) {
            for (0..m.candidates.items.len) |offset| {
                const candidate = m.candidates.items[(round + offset) % m.candidates.items.len];
                if (!m.settings.enableIpv6 and std.mem.startsWith(u8, candidate.peer.text(), "[")) continue;
                try m.appendDiscoverySourceLocked(&learned, candidate.peer.text());
                if (learned.len == max_discovery_sources) break;
            }
        }

        var out: DiscoveryBatch = .{};
        for (known.items[0..@min(known.len, 2)]) |source| try m.appendDiscoverySourceLocked(&out, source.text());
        for (learned.items[0..@min(learned.len, 2)]) |source| try m.appendDiscoverySourceLocked(&out, source.text());
        for (known.items[@min(known.len, 2)..known.len]) |source| try m.appendDiscoverySourceLocked(&out, source.text());
        for (learned.items[@min(learned.len, 2)..learned.len]) |source| try m.appendDiscoverySourceLocked(&out, source.text());
        return out;
    }
    fn appendDiscoverySourceLocked(m: *Manager, batch: *DiscoveryBatch, source: []const u8) !void {
        if (batch.len == max_discovery_sources) return;
        const endpoint = p2p.Endpoint.parse(source, try m.config.chain()) catch return;
        defer endpoint.deinit();
        const peer = Label.init(endpoint.text);
        if (m.blacklisted(peer.text())) return;
        if (!m.settings.enableIpv6 and !m.config.p2p.regtest_discovery and std.mem.startsWith(u8, peer.text(), "[")) return;
        if (m.discovery_cooldowns.get(peer)) |retry_after| if (retry_after > rt.mono()) return;
        for (batch.items[0..batch.len]) |existing| if (std.mem.eql(u8, existing.text(), peer.text())) return;
        batch.items[batch.len] = peer;
        batch.len += 1;
    }
    fn cooldownDiscoverySourceLocked(m: *Manager, source: Label, succeeded: bool) !void {
        if (!m.discovery_cooldowns.contains(source) and m.discovery_cooldowns.count() >= max_source_cooldowns) {
            var oldest: ?Label = null;
            var retry_after: i64 = std.math.maxInt(i64);
            var it = m.discovery_cooldowns.iterator();
            while (it.next()) |entry| if (entry.value_ptr.* < retry_after) {
                oldest = entry.key_ptr.*;
                retry_after = entry.value_ptr.*;
            };
            if (oldest) |peer| _ = m.discovery_cooldowns.remove(peer);
        }
        const duration = if (succeeded) source_success_cooldown_ms else source_failure_cooldown_ms;
        try m.discovery_cooldowns.put(source, rt.mono() + duration);
    }
    fn discoverFrom(m: *Manager, source: []const u8, generation: u64, slot: usize) ![]p2p.Candidate {
        const endpoint = try p2p.Endpoint.parse(source, try m.config.chain());
        var peer = p2p.Peer.init(endpoint, try m.config.chain(), m.engine);
        defer peer.deinit();
        peer.local_discovery = m.config.p2p.regtest_discovery;
        m.gate.lock();
        if (generation != m.discovery_generation or m.stopped.load(.acquire)) {
            m.gate.unlock();
            return error.Canceled;
        }
        if (slot >= m.discovery_active.len or m.discovery_active[slot] != null) {
            m.gate.unlock();
            return error.DiscoveryCapacity;
        }
        m.discovery_active[slot] = &peer;
        m.gate.unlock();
        defer {
            m.gate.lock();
            if (m.discovery_active[slot] == &peer) m.discovery_active[slot] = null;
            m.gate.unlock();
        }
        return peer.discover();
    }
    fn mergeCandidatesLocked(m: *Manager, found: []const p2p.Candidate) !usize {
        try m.candidates.ensureUnusedCapacity(@min(found.len, max_candidates - m.candidates.items.len));
        var known = std.AutoHashMap(Label, void).init(rt.alloc);
        defer known.deinit();
        try known.ensureTotalCapacity(@intCast(@min(max_candidates, m.candidates.items.len + found.len)));
        for (m.candidates.items) |candidate| known.putAssumeCapacity(candidate.peer, {});
        const now = rt.now();
        var added: usize = 0;
        for (found) |entry| {
            if (m.candidates.items.len >= max_candidates) break;
            var candidate = entry;
            m.normalizeCandidate(&candidate) catch |err| {
                if (err == error.OutOfMemory) return err;
                continue;
            };
            if (m.candidateExcluded(&candidate.peer) or known.contains(candidate.peer)) continue;
            candidate.time_ms = now;
            m.candidates.appendAssumeCapacity(candidate);
            m.address_dirty = true;
            known.putAssumeCapacity(candidate.peer, {});
            added += 1;
        }
        m.updateRefillStateLocked();
        return added;
    }
};

const DiscoveryTask = struct {
    manager: *Manager,
    source: Label,
    generation: u64,
    slot: usize,
    result: anyerror![]p2p.Candidate = undefined,

    fn run(task: *DiscoveryTask) void {
        task.result = task.manager.discoverFrom(task.source.text(), task.generation, task.slot);
    }
};

const DiscoveryOutcome = struct {
    added: usize = 0,
    found: bool = false,
    canceled: bool = false,
    last_error: Label = .{},
};

fn runDiscoveryBatch(m: *Manager, sources: []const Label, generation: u64) [discovery_parallelism]DiscoveryTask {
    var tasks: [discovery_parallelism]DiscoveryTask = undefined;
    var threads: [discovery_parallelism]?std.Thread = @splat(null);
    for (sources, 0..) |source, i| {
        tasks[i] = .{ .manager = m, .source = source, .generation = generation, .slot = i };
        threads[i] = std.Thread.spawn(.{ .stack_size = 512 * 1024 }, DiscoveryTask.run, .{&tasks[i]}) catch blk: {
            DiscoveryTask.run(&tasks[i]);
            break :blk null;
        };
    }
    for (sources, 0..) |_, i| if (threads[i]) |thread| thread.join();
    return tasks;
}

/// Called with the manager gate unlocked. Reacquires it only to merge results.
fn runDiscoverySources(m: *Manager, sources: DiscoveryBatch, generation: u64) DiscoveryOutcome {
    var outcome: DiscoveryOutcome = .{};
    var offset: usize = 0;
    while (offset < sources.len) {
        const end = @min(offset + discovery_parallelism, sources.len);
        const tasks = runDiscoveryBatch(m, sources.items[offset..end], generation);
        const count = end - offset;
        m.gate.lock();
        if (generation != m.discovery_generation or m.stopped.load(.acquire) or rt.stopping.load(.acquire)) {
            for (tasks[0..count]) |task| {
                if (task.result) |found| rt.alloc.free(found) else |_| {}
            }
            m.gate.unlock();
            outcome.canceled = true;
            return outcome;
        }
        for (tasks[0..count]) |task| {
            const found = task.result catch |err| {
                m.cooldownDiscoverySourceLocked(task.source, false) catch {};
                outcome.last_error = Label.init(@errorName(err));
                rt.debugLog("p2p discovery failed", .{ .reason = @errorName(err), .peer = task.source.text() });
                continue;
            };
            defer rt.alloc.free(found);
            const succeeded = found.len > 0;
            m.cooldownDiscoverySourceLocked(task.source, succeeded) catch |err| {
                outcome.last_error = Label.init(@errorName(err));
            };
            outcome.found = outcome.found or succeeded;
            outcome.added += m.mergeCandidatesLocked(found) catch |err| {
                outcome.last_error = Label.init(@errorName(err));
                continue;
            };
        }
        m.gate.unlock();
        offset = end;
    }
    return outcome;
}

pub fn validateSettings(s: Settings) !void {
    if (s.targetPeers < 1 or s.targetPeers > 128 or s.inactiveHours < 1 or s.inactiveHours > 168 or s.fixedInactiveHours < 1 or s.fixedInactiveHours > 168) return error.InvalidPeerSettings;
}
fn normalizeLabel(label: *Label, network: @import("address.zig").Network) !void {
    if (label.len == 0 or label.len > label.data.len) return error.InvalidPeerState;
    const endpoint = p2p.Endpoint.parse(label.text(), network) catch return error.InvalidPeerState;
    defer endpoint.deinit();
    label.* = Label.init(endpoint.text);
}

fn testConfig(path: []const u8) Config {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    return .{ .runtime = .{ .data_dir = path }, .p2p = .{ .enabled = false }, .api = .{ .p2p_fast_peer_uuid = "11111111-1111-4111-8111-111111111111" } };
}
const oversized_blacklist_count = 4097;
fn oversizedBlacklistPeers(a: std.mem.Allocator) ![][]const u8 {
    const peers = try a.alloc([]const u8, oversized_blacklist_count);
    for (peers, 0..) |*peer, i| peer.* = try std.fmt.allocPrint(a, "blocked-{d}.example.com:8333", .{i});
    return peers;
}

fn testPath(tmp: *const std.testing.TmpDir) ![]u8 {
    return std.fs.path.join(std.testing.allocator, &.{ ".zig-cache", "tmp", &tmp.sub_path });
}
fn writePaddedFile(path: []const u8, contents: []const u8, total_len: usize) !void {
    if (contents.len > total_len) return error.ContentExceedsPaddedLength;
    const bytes = try rt.alloc.alloc(u8, total_len);
    defer rt.alloc.free(bytes);
    @memcpy(bytes[0..contents.len], contents);
    @memset(bytes[contents.len..], ' ');
    try rt.atomicFile(path, bytes);
}

test "peer state loads a main snapshot larger than the previous byte limit" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    const snapshot = try rt.json(rt.alloc, State{ .settings = .{}, .records = &.{}, .blacklist = &.{} });
    defer rt.alloc.free(snapshot);
    try writePaddedFile(m.address_path, snapshot, 16 * 1024 * 1024 + 1);

    try m.load();
    try std.testing.expectEqual(@as(usize, 0), m.records.items.len);
}

test "peer state migrates a mirror larger than the previous byte limit" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    const mirror = try rt.json(rt.alloc, &[_][]const u8{"8.8.8.8:8333"});
    defer rt.alloc.free(mirror);
    try writePaddedFile(m.mirror, mirror, 1024 * 1024 + 1);

    try m.load();
    try std.testing.expectEqual(@as(usize, 1), m.fixedCount());
    try std.testing.expectEqualStrings("8.8.8.8:8333", m.records.items[0].peer.text());
}

test "peer candidates are stored separately from the authoritative state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    try m.candidates.append(.{ .peer = Label.init("8.8.8.8:8333"), .time_ms = rt.now() });
    m.dirty = true;
    m.address_dirty = true;
    try m.saveLocked();

    const state = try rt.readFileUnbounded(rt.alloc, m.address_path);
    defer rt.alloc.free(state);
    try std.testing.expect(std.mem.indexOf(u8, state, "\"candidates\"") == null);

    const address_path = try std.fs.path.join(rt.alloc, &.{ path, "p2p-fast-addresses.json" });
    defer rt.alloc.free(address_path);
    const addresses = try rt.readFileUnbounded(rt.alloc, address_path);
    defer rt.alloc.free(addresses);
    try std.testing.expect(std.mem.indexOf(u8, addresses, "\"data\"") == null);
    const pool = try rt.readFileUnbounded(rt.alloc, m.path);
    defer rt.alloc.free(pool);
    try std.testing.expectEqualStrings("[\"8.8.8.8:8333\"]", pool);
}

test "version two state migrates to compact state and discards legacy candidates" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    var candidates = [_]p2p.Candidate{.{ .peer = Label.init("8.8.8.8:8333"), .time_ms = rt.now() }};
    const legacy = try rt.json(rt.alloc, LoadedState(Blocked){ .version = 2, .settings = .{}, .records = &.{}, .blacklist = &.{}, .candidates = &candidates });
    defer rt.alloc.free(legacy);
    try rt.atomicFile(m.path, legacy);

    try m.start();

    const state = try rt.readFileUnbounded(rt.alloc, m.address_path);
    defer rt.alloc.free(state);
    var parsed_state = try rt.parse(rt.alloc, state);
    defer parsed_state.deinit();
    try std.testing.expectEqual(@as(i64, 4), rt.get(parsed_state.value, "version").integer);
    try std.testing.expect(rt.get(parsed_state.value, "candidates") == .null);

    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expectEqual(@as(usize, 0), restored.candidates.items.len);
}

test "peer address cache loads a file larger than the previous byte limit" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    const candidates = [_][]const u8{"8.8.8.8:8333"};
    const encoded = try rt.json(rt.alloc, &candidates);
    defer rt.alloc.free(encoded);
    const address_path = try std.fs.path.join(rt.alloc, &.{ path, "p2p-fast-addresses.json" });
    defer rt.alloc.free(address_path);
    try writePaddedFile(m.path, encoded, 1024 * 1024 + 1);

    try m.load();
    try std.testing.expectEqual(@as(usize, 1), m.candidates.items.len);
}

test "peer policy promotes winners expires inactive records and protects configured peers" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    const now: i64 = 1000000000;
    (try m.record("8.8.8.8:8333")).* = .{ .peer = Label.init("8.8.8.8:8333"), .automatic = true, .wins = 2, .last_win = now - 100, .selected = now - 500 };
    (try m.record("1.1.1.1:8333")).* = .{ .peer = Label.init("1.1.1.1:8333"), .fixed = true, .fixed_since = now - 25 * 3600000 };
    (try m.record("9.9.9.9:8333")).* = .{ .peer = Label.init("9.9.9.9:8333"), .automatic = true, .selected = now - 25 * 3600000 };
    (try m.record("127.0.0.1:8333")).* = .{ .peer = Label.init("127.0.0.1:8333"), .configured = true, .fixed = true, .fixed_since = 1 };
    try m.policyLocked(now, false);
    try std.testing.expect(m.records.items[0].fixed and !m.records.items[0].automatic);
    try std.testing.expectEqual(now, m.records.items[0].fixed_since);
    try std.testing.expect(m.blacklisted("1.1.1.1:8333") and m.blacklisted("9.9.9.9:8333"));
    try std.testing.expect(m.records.items[3].fixed and !m.blacklisted("127.0.0.1:8333"));
    try m.saveLocked();
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expect(restored.records.items[0].fixed);
    try std.testing.expectEqual(@as(u64, 2), restored.records.items[0].wins);
    try std.testing.expect(restored.blacklisted("9.9.9.9:8333"));
    try std.testing.expect(!(restored.findRecord("127.0.0.1:8333") orelse return error.TestUnexpectedResult).configured);
}
test "automatic candidate selection respects blacklist IPv6 target and exhaustion" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    const now: i64 = 40 * 86400000;
    m.settings.targetPeers = 2;
    try m.blacklistPeer("8.8.8.8:8333", .removed, rt.now());
    try m.candidates.appendSlice(&.{ .{ .peer = Label.init("8.8.8.8:8333"), .time_ms = now }, .{ .peer = Label.init("[2606:4700:4700::1111]:8333"), .time_ms = now }, .{ .peer = Label.init("1.1.1.1:8333"), .time_ms = 1 }, .{ .peer = Label.init("9.9.9.9:8333"), .time_ms = now - 1 } });
    try m.policyLocked(now, true);
    try std.testing.expectEqual(@as(usize, 2), m.autoCount());
    try std.testing.expect((try m.record("1.1.1.1:8333")).automatic);
    try std.testing.expect((try m.record("9.9.9.9:8333")).automatic);
    m.settings.enableIpv6 = true;
    try m.policyLocked(now, true);
    try std.testing.expectEqual(@as(usize, 2), m.autoCount());
    m.settings.targetPeers = 1;
    m.settings.enableIpv6 = false;
    try m.policyLocked(now, true);
    try std.testing.expectEqual(@as(usize, 1), m.autoCount());
    try std.testing.expect(!(try m.record("[2606:4700:4700::1111]:8333")).automatic);
    try m.policyLocked(now + 25 * 3600000, true);
    try std.testing.expectEqual(@as(usize, 0), m.autoCount());
    try std.testing.expect(m.blacklisted("1.1.1.1:8333"));
}
test "peer mutations roll back failed state commits and export mirrors remain nonauthoritative" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    try std.testing.expect(try m.remove("8.8.8.8:8333"));
    const primary = m.address_path;
    const blocked = try std.fs.path.join(rt.alloc, &.{ path, "no-parent", "state.json" });
    defer rt.alloc.free(blocked);
    m.address_path = blocked;
    const result = m.add("8.8.8.8:8333");
    try std.testing.expect(if (result) |_| false else |_| true);
    try std.testing.expect(m.blacklisted("8.8.8.8:8333") and !(try m.record("8.8.8.8:8333")).fixed);
    const clear = m.clearBlacklist(null);
    try std.testing.expect(if (clear) |_| false else |_| true);
    try std.testing.expect(m.blacklisted("8.8.8.8:8333"));
    m.address_path = primary;
    const bad_mirror = try std.fmt.allocPrint(rt.alloc, "{s}.tmp", .{m.mirror});
    defer rt.alloc.free(bad_mirror);
    try rt.mkdir(bad_mirror);
    try m.add("8.8.8.8:8333");
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expect((try restored.record("8.8.8.8:8333")).fixed and !restored.blacklisted("8.8.8.8:8333"));
}
test "peer JSON imports merge idempotently and invalid snapshots fail closed" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    (try m.record("8.8.8.8:8333")).fixed_since = 12345;
    (try m.record("8.8.8.8:8333")).wins = 7;
    _ = try m.importCounted(&.{ "NODE.EXAMPLE:8333", "node.example:8333" });
    try std.testing.expectEqual(@as(usize, 2), m.fixedCount());
    _ = try m.importCounted(&.{ "8.8.8.8:8333", "node.example:8333" });
    try std.testing.expectEqual(@as(i64, 12345), (try m.record("8.8.8.8:8333")).fixed_since);
    try std.testing.expectEqual(@as(u64, 7), (try m.record("8.8.8.8:8333")).wins);
    try m.add("9.9.9.9:8333");
    try std.testing.expect(try m.remove("9.9.9.9:8333"));
    _ = try m.importCounted(&.{"9.9.9.9:8333"});
    try std.testing.expect(!m.blacklisted("9.9.9.9:8333") and (try m.record("9.9.9.9:8333")).fixed);
    const bad_import = m.importCounted(&.{ "1.1.1.1:8333", "http://invalid/path" });
    try std.testing.expect(if (bad_import) |_| false else |_| true);
    try std.testing.expectEqual(@as(usize, 3), m.fixedCount());
    try std.testing.expect((try m.record("8.8.8.8:8333")).fixed);
    const invalid_peer: [257]u8 = @splat('a');
    const broken: AddressRecord = .{ .peer = &invalid_peer, .fixed = true, .automatic = false, .wins = 0, .last_win = 0, .fixed_since = 0, .selected = 0 };
    const bytes = try rt.json(rt.alloc, State{ .settings = .{}, .records = &.{broken}, .blacklist = &.{} });
    defer rt.alloc.free(bytes);
    try rt.atomicFile(m.address_path, bytes);
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try std.testing.expectError(error.InvalidPeerState, restored.load());
    try std.testing.expectEqual(@as(usize, 0), restored.records.items.len);
    try rt.atomicFile(m.address_path, "{\"version\":999}");
    try std.testing.expectError(error.InvalidPeerState, restored.load());
    _ = try m.importCounted(&.{"1.1.1.1:8333"});
    try std.testing.expect(!m.blacklisted("8.8.8.8:8333") and (try m.record("8.8.8.8:8333")).fixed and (try m.record("1.1.1.1:8333")).fixed);
}

test "incremental peer imports enforce the combined limit and roll back failed commits" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    const primary = m.address_path;
    const blocked = try std.fs.path.join(rt.alloc, &.{ path, "missing", "state.json" });
    defer rt.alloc.free(blocked);
    m.address_path = blocked;
    const failed = m.importCounted(&.{"1.1.1.1:8333"});
    try std.testing.expect(if (failed) |_| false else |_| true);
    try std.testing.expectEqual(@as(usize, 1), m.fixedCount());
    try std.testing.expect(!m.blacklisted("8.8.8.8:8333"));
    m.address_path = primary;
    for (0..127) |i| {
        var text: [64]u8 = undefined;
        const peer = try std.fmt.bufPrint(&text, "127.0.0.1:{d}", .{10000 + i});
        try m.addRecord(peer);
    }
    _ = try m.importCounted(&.{ "8.8.8.8:8333", "8.8.8.8:8333" });
    try std.testing.expectError(error.FixedPeerLimit, m.importCounted(&.{"1.1.1.1:8333"}));
    try std.testing.expectEqual(@as(usize, 128), m.fixedCount());
}

test "discovery batches learned candidates and keeps regtest isolated" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    var c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    const fallback = try m.discoverySourcesLocked(0, true);
    try std.testing.expectEqual(@as(usize, 2), fallback.len);
    try std.testing.expectEqualStrings(seeds[0], fallback.items[0].text());
    try m.candidates.append(.{ .peer = Label.init("8.8.8.8:8333"), .time_ms = rt.now() });
    var primary = try m.discoverySourcesLocked(0, false);
    try std.testing.expectEqual(@as(usize, 1), primary.len);
    try std.testing.expectEqualStrings("8.8.8.8:8333", primary.items[0].text());
    try m.blacklistPeer("8.8.8.8:8333", .removed, rt.now());
    primary = try m.discoverySourcesLocked(0, false);
    try std.testing.expectEqual(@as(usize, 0), primary.len);
    c.p2p.regtest_discovery = true;
    c.p2p.discovery_seeds = &.{"127.0.0.1:18444"};
    for (0..6) |round| {
        const local = try m.discoverySourcesLocked(round, false);
        try std.testing.expectEqual(@as(usize, 1), local.len);
        try std.testing.expectEqualStrings("127.0.0.1:18444", local.items[0].text());
    }
}

test "discovery cooldown suppresses repeated timeouts until retry expires" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    var sources = try m.discoverySourcesLocked(0, true);
    try std.testing.expectEqualStrings(seeds[0], sources.items[0].text());
    try m.cooldownDiscoverySourceLocked(sources.items[0], false);
    sources = try m.discoverySourcesLocked(0, true);
    try std.testing.expectEqual(@as(usize, 1), sources.len);
    try std.testing.expectEqualStrings(seeds[1], sources.items[0].text());
}

test "peer retry expiry blacklists runtime entries while zero-win peers remain unranked" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    e.activity = .{ .salt = @splat(0) };
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.addRecord("8.8.8.8:8333");
    (try m.record("1.1.1.1:8333")).configured = true;
    for ([_][]const u8{ "8.8.8.8:8333", "1.1.1.1:8333" }, 0..) |text, i| {
        const p = try rt.alloc.create(p2p.Peer);
        p.* = p2p.Peer.init(try p2p.Endpoint.parse(text, .mainnet), .mainnet, &e);
        p.configured = i == 1;
        p.state = Label.init("failed");
        p.retry_started_mono = rt.mono() - p2p.retry_limit_ms - 100;
        try m.live.append(p);
    }
    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const snapshots = try m.snapshots(arena.allocator());
    try std.testing.expect(snapshots[0].fastRank == 0 and snapshots[1].fastRank == 0);
    try m.policyLocked(rt.now(), false);
    try std.testing.expect(m.blacklisted("8.8.8.8:8333"));
    try std.testing.expect(!m.blacklisted("1.1.1.1:8333"));
}

test "peer blacklist retains more than 4096 entries across persistence and paging" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();

    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const peers = try oversizedBlacklistPeers(a);
    for (peers, 0..) |peer, i| try m.blacklistPeer(peer, .removed, @intCast(i));

    try std.testing.expectEqual(oversized_blacklist_count, m.blacklist.items.len);
    try std.testing.expect(m.blacklisted(peers[0]));
    m.dirty = true;
    try m.saveLocked();

    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expectEqual(oversized_blacklist_count, restored.blacklist.items.len);
    try std.testing.expect(restored.blacklisted(peers[0]));
    try std.testing.expect(restored.blacklisted(peers[oversized_blacklist_count - 1]));

    const oldest = try restored.blockedPage(a, .{ .offset = oversized_blacklist_count - 1, .limit = 1 });
    try std.testing.expectEqual(oversized_blacklist_count, oldest.total);
    try std.testing.expectEqual(@as(usize, 1), oldest.items.len);
    try std.testing.expectEqualStrings(peers[0], oldest.items[0].peer);
}

test "legacy peer state migrates blacklists larger than 4096" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var version_one = try Manager.init(&c, &e);
    defer version_one.deinit();
    var version_three = try Manager.init(&c, &e);
    defer version_three.deinit();

    var arena = std.heap.ArenaAllocator.init(rt.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const peers = try oversizedBlacklistPeers(a);
    const v1_blacklist = try a.alloc(Label, peers.len);
    const v3_blacklist = try a.alloc(Blocked, peers.len);
    for (peers, 0..) |peer, i| {
        v1_blacklist[i] = Label.init(peer);
        v3_blacklist[i] = .{ .peer = Label.init(peer), .reason = .removed, .blockedMs = @intCast(i) };
    }

    const v1_state = try rt.json(a, LoadedState(Label){ .version = 1, .settings = .{}, .records = &.{}, .blacklist = v1_blacklist });
    try version_one.loadLegacyState(v1_state, 1);
    try std.testing.expectEqual(oversized_blacklist_count, version_one.blacklist.items.len);
    try std.testing.expect(version_one.blacklisted(peers[0]));

    const v3_state = try rt.json(a, LoadedState(Blocked){ .version = 3, .settings = .{}, .records = &.{}, .blacklist = v3_blacklist });
    try version_three.loadLegacyState(v3_state, 3);
    try std.testing.expectEqual(oversized_blacklist_count, version_three.blacklist.items.len);
    try std.testing.expect(version_three.blacklisted(peers[oversized_blacklist_count - 1]));
}

test "version one blacklist migrates with unknown reason and keeps peer history" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    var records = [_]Record{.{ .peer = Label.init("8.8.8.8:8333"), .fixed = true, .wins = 9, .fixed_since = 1234 }};
    var blocked = [_]Label{Label.init("NODE.EXAMPLE:8333")};
    const bytes = try rt.json(rt.alloc, LoadedState(Label){ .version = 1, .settings = .{}, .records = &records, .blacklist = &blocked, .candidates = &.{} });
    defer rt.alloc.free(bytes);
    try rt.atomicFile(m.path, bytes);
    try m.load();
    try std.testing.expectEqualStrings("node.example:8333", m.blacklist.items[0].peer.text());
    try std.testing.expectEqual(.unknown, m.blacklist.items[0].reason);
    try std.testing.expectEqual(null, m.blacklist.items[0].blockedMs);
    try m.saveLocked();
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expectEqual(@as(u64, 9), restored.records.items[0].wins);
    try std.testing.expect(restored.blacklisted("node.example:8333"));
    try std.testing.expect(try restored.clearBlacklist("node.example:8333"));
}

test "candidate queue when refilled and restarted selects oldest insertion first" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    const first: p2p.Candidate = .{ .peer = Label.init("9.9.9.9:8333"), .time_ms = 100 };
    const second: p2p.Candidate = .{ .peer = Label.init("8.8.8.8:8333"), .time_ms = 1 };
    try std.testing.expectEqual(@as(usize, 2), try m.mergeCandidatesLocked(&.{ first, second }));
    try std.testing.expectEqual(@as(usize, 1), try m.mergeCandidatesLocked(&.{ .{ .peer = first.peer, .time_ms = 9999 }, .{ .peer = Label.init("1.1.1.1:8333"), .time_ms = 10000 } }));
    m.dirty = true;
    try m.saveLocked();
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    restored.settings.targetPeers = 1;
    try restored.fillAutomatic(rt.now(), 0);
    try std.testing.expectEqualStrings("9.9.9.9:8333", restored.records.items[0].peer.text());
    try std.testing.expectEqualStrings("8.8.8.8:8333", restored.candidates.items[0].peer.text());
}

test "candidate persistence when input overlaps states keeps only unique eligible addresses" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    var c = testConfig(path);
    c.bitcoind.p2p_fast_peer = "8.8.4.4:8333";
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    (try m.record("1.1.1.1:8333")).automatic = true;
    try m.blacklistPeer("9.9.9.9:8333", .removed, rt.now());
    m.dirty = true;
    try m.saveLocked();
    try rt.atomicFile(m.path, "[\"8.8.8.8:8333\",\"1.1.1.1:8333\",\"9.9.9.9:8333\",\"8.8.4.4:8333\",\"1.0.0.1:8333\",\"1.0.0.1:08333\",\"[2606:4700:4700::1111]:8333\",\"208.67.222.222:8333\"]");
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try restored.saveLocked();
    const bytes = try rt.readFileUnbounded(rt.alloc, restored.path);
    defer rt.alloc.free(bytes);
    try std.testing.expectEqualStrings("[\"1.0.0.1:8333\",\"208.67.222.222:8333\"]", bytes);
}

test "candidate refill when count crosses low watermark starts below target times five" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    var c = testConfig(path);
    c.p2p.enabled = true;
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    for (0..150) |i| {
        var buf: [64]u8 = undefined;
        try m.candidates.append(.{ .peer = Label.init(try std.fmt.bufPrint(&buf, "8.8.8.8:{d}", .{10000 + i})), .time_ms = 1 });
    }
    m.discovery_refill = false;
    m.updateRefillStateLocked();
    try std.testing.expect(!m.discovery_refill);
    _ = m.removeCandidate("8.8.8.8:10000");
    try std.testing.expect(m.discovery_refill);
    _ = try m.mergeCandidatesLocked(&.{.{ .peer = Label.init("1.1.1.1:8333"), .time_ms = 1 }});
    try std.testing.expect(m.discovery_refill);
    try m.fillAutomatic(rt.now(), 0);
    try std.testing.expectEqual(@as(usize, 30), m.autoCount());
    try std.testing.expectEqualStrings("8.8.8.8:10001", m.records.items[0].peer.text());
    try std.testing.expectEqualStrings("8.8.8.8:10031", m.candidates.items[0].peer.text());
}

test "candidate limit when duplicates precede unique entries applies after deduplication" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    const peers = try rt.alloc.alloc([]const u8, 4100);
    defer rt.alloc.free(peers);
    @memset(peers, "8.8.8.8:8333");
    peers[4099] = "1.1.1.1:8333";
    const bytes = try rt.json(rt.alloc, peers);
    defer rt.alloc.free(bytes);
    try rt.atomicFile(m.path, bytes);
    try m.load();
    try std.testing.expectEqual(@as(usize, 2), m.candidates.items.len);
    try std.testing.expectEqualStrings("1.1.1.1:8333", m.candidates.items[1].peer.text());
    const found = try rt.alloc.alloc(p2p.Candidate, 4100);
    defer rt.alloc.free(found);
    for (found, 0..) |*candidate, i| {
        var buf: [64]u8 = undefined;
        candidate.* = .{ .peer = Label.init(try std.fmt.bufPrint(&buf, "8.8.4.4:{d}", .{10000 + i})), .time_ms = 1 };
    }
    _ = try m.mergeCandidatesLocked(found);
    try std.testing.expectEqual(@as(usize, 4096), m.candidates.items.len);
    try std.testing.expect(!m.discovery_refill);
    try m.saveLocked();
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expectEqual(@as(usize, 4096), restored.candidates.items.len);
}

test "stale export mirror when authoritative state exists cannot resurrect peers" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    try rt.atomicFile(m.mirror, "[\"1.1.1.1:8333\"]");
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expectEqual(@as(usize, 1), restored.fixedCount());
    try std.testing.expectEqualStrings("8.8.8.8:8333", restored.records.items[0].peer.text());
    try restored.saveLocked();
    const bytes = try rt.readFileUnbounded(rt.alloc, restored.mirror);
    defer rt.alloc.free(bytes);
    try std.testing.expectEqualStrings("[\"8.8.8.8:8333\"]", bytes);
}

test "auxiliary pool failure after state commit retries without reverting membership" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    _ = try m.mergeCandidatesLocked(&.{.{ .peer = Label.init("8.8.8.8:8333"), .time_ms = 1 }});
    m.dirty = true;
    try m.saveLocked();
    const blocked = try std.fmt.allocPrint(rt.alloc, "{s}.tmp", .{m.path});
    defer rt.alloc.free(blocked);
    try rt.mkdir(blocked);
    try m.add("8.8.8.8:8333");
    try std.testing.expect(m.records.items[0].fixed and m.address_dirty);
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try restored.load();
    try std.testing.expect(restored.records.items[0].fixed);
    try std.testing.expectEqual(@as(usize, 0), restored.candidates.items.len);
    try std.Io.Dir.cwd().deleteDir(rt.io, blocked);
    try m.saveLocked();
    try std.testing.expect(!m.address_dirty);
}

test "candidate only checkpoint when primary unavailable writes pool independently" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    const blocked = try std.fmt.allocPrint(rt.alloc, "{s}.tmp", .{m.address_path});
    defer rt.alloc.free(blocked);
    try rt.mkdir(blocked);
    _ = try m.mergeCandidatesLocked(&.{.{ .peer = Label.init("1.1.1.1:8333"), .time_ms = 1 }});
    try m.saveLocked();
    const bytes = try rt.readFileUnbounded(rt.alloc, m.path);
    defer rt.alloc.free(bytes);
    try std.testing.expectEqualStrings("[\"1.1.1.1:8333\"]", bytes);
}

test "probe reservations bound concurrency and reject results for a replaced peer" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    const peer = try rt.alloc.create(p2p.Peer);
    peer.* = p2p.Peer.init(try p2p.Endpoint.parse("127.0.0.1:19000", .mainnet), .mainnet, &e);
    peer.instance = 1;
    try m.live.append(peer);
    const old_probe = try m.reserveProbeLocked(peer.endpoint.text);
    try std.testing.expectError(error.ProbeInProgress, m.reserveProbeLocked(peer.endpoint.text));
    for ([_][]const u8{ "127.0.0.1:19001", "127.0.0.1:19002", "127.0.0.1:19003" }) |other| _ = try m.reserveProbeLocked(other);
    try std.testing.expectError(error.ProbeCapacity, m.reserveProbeLocked("127.0.0.1:19004"));
    peer.instance = 2;
    peer.probing = false;
    m.finishProbeLocked(old_probe, 1.25, 5);
    try std.testing.expectEqual(@as(u32, 0), peer.ping_samples);
    const current_probe = try m.reserveProbeLocked(peer.endpoint.text);
    m.finishProbeLocked(current_probe, 2.5, 4);
    try std.testing.expectEqual(@as(?f64, 2.5), peer.latency);
    try std.testing.expectEqual(@as(u32, 4), peer.ping_samples);
}
