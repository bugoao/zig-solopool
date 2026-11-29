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
const Blocked = struct { peer: Label, reason: BlockReason, blockedMs: ?i64 };
const Record = struct { peer: Label, fixed: bool = false, automatic: bool = false, configured: bool = false, wins: u64 = 0, last_win: i64 = 0, fixed_since: i64 = 0, selected: i64 = 0 };
const State = struct { version: u32 = 2, settings: Settings, records: []const Record, blacklist: []const Blocked, candidates: []const p2p.Candidate };
fn LoadedState(comptime Entry: type) type {
    return struct { version: u32, settings: Settings, records: []Record, blacklist: []Entry, candidates: []p2p.Candidate };
}
const seeds = [_][]const u8{ "seed.bitcoin.sipa.be:8333", "dnsseed.bluematt.me:8333", "seed.bitcoin.jonasschnelli.ch:8333", "seed.bitcoin.sprovoost.nl:8333", "dnsseed.emzy.de:8333", "seed.bitcoin.wiz.biz:8333" };
const discovery_interval_ms = 20_000;
const peer_loss_window_ms = 30_000;
const probe_limit = 4;
const Probe = struct { peer: Label = .{}, instance: u64 = 0 };
const Discovery = struct { state: enum { idle, queued, running, disabled } = .idle, startedMs: i64 = 0, completedMs: i64 = 0, candidatesAdded: usize = 0, lastError: []const u8 = "" };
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
const CandidateRow = struct {
    peer: []const u8,
    lastSeenMs: i64,
    state: enum { eligible, configured, fixed, automatic, blocked, ipv6_disabled, expired },
};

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
    discovery_active: ?*p2p.Peer = null,
    discovery_wake: std.Io.Condition = .init,
    discovery_requested: bool = true,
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
    mirror: []const u8,
    last_discovery: i64 = 0,
    last_error: Label = .{},
    dirty: bool = false,
    mirrored_fixed: [128]Label = undefined,
    mirrored_count: ?usize = null,
    mirror_warned: bool = false,
    history_dirty: bool = false,
    first_offline_mono: ?i64 = null,
    offline_warned: bool = false,

    const Backup = struct {
        records: []Record,
        blacklist: []Blocked,
        settings: Settings,
        dirty: bool,
        fn capture(m: *Manager, a: std.mem.Allocator) !Backup {
            return .{ .records = try a.dupe(Record, m.records.items), .blacklist = try a.dupe(Blocked, m.blacklist.items), .settings = m.settings, .dirty = m.dirty };
        }
        fn restore(b: Backup, m: *Manager) void {
            m.records.clearRetainingCapacity();
            m.records.appendSliceAssumeCapacity(b.records);
            m.blacklist.clearRetainingCapacity();
            m.blacklist.appendSliceAssumeCapacity(b.blacklist);
            m.settings = b.settings;
            m.dirty = b.dirty;
        }
    };

    pub fn init(c: *const Config, e: *Engine) !Manager {
        const path = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "p2p-fast-auto.json" });
        errdefer rt.alloc.free(path);
        const mirror = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "p2p-fast-peers.json" });
        errdefer rt.alloc.free(mirror);
        return .{ .config = c, .engine = e, .path = path, .mirror = mirror, .settings = .{ .enabled = c.p2p.auto_enabled, .targetPeers = c.p2p.target_peers, .inactiveHours = c.p2p.inactive_hours, .fixedInactiveHours = c.p2p.fixed_inactive_hours, .enableIpv6 = c.p2p.enable_ipv6 }, .records = rt.List(Record).init(rt.alloc), .blacklist = rt.List(Blocked).init(rt.alloc), .candidates = rt.List(p2p.Candidate).init(rt.alloc), .live = rt.List(*p2p.Peer).init(rt.alloc), .retiring = rt.List(*p2p.Peer).init(rt.alloc) };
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
        rt.alloc.free(m.path);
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
    fn blockedIndex(m: *Manager, text: []const u8) ?usize {
        for (m.blacklist.items, 0..) |b, i| if (std.mem.eql(u8, b.peer.text(), text)) return i;
        return null;
    }
    fn blacklistPeer(m: *Manager, text: []const u8, reason: BlockReason, now: i64) !void {
        if (m.blacklisted(text)) return;
        if (m.blacklist.items.len >= 4096) _ = m.blacklist.orderedRemove(0);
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
        const bytes = try rt.json(rt.alloc, State{ .settings = m.settings, .records = m.records.items, .blacklist = m.blacklist.items, .candidates = m.candidates.items });
        defer rt.alloc.free(bytes);
        // One authoritative rename commits settings, membership and history.
        // A failed export mirror must not roll back an already committed state.
        try rt.atomicFile(m.path, bytes);
        m.dirty = false;
        m.history_dirty = false;
        m.healthy.store(true, .release);
        m.syncMirrorLocked();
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
        try rt.atomicFile(m.mirror, mirror);
        for (fixed[0..count], m.mirrored_fixed[0..count]) |peer, *label| label.* = Label.init(peer);
        m.mirrored_count = count;
    }
    pub fn load(m: *Manager) !void {
        const bytes = rt.readFile(rt.alloc, m.path, 16 * 1024 * 1024) catch |err| {
            if (err == error.FileNotFound) return m.migrateMirror();
            return err;
        };
        defer rt.alloc.free(bytes);
        var parsed = rt.parse(rt.alloc, bytes) catch return error.InvalidPeerState;
        defer parsed.deinit();
        const version = rt.get(parsed.value, "version");
        if (version == .null) {
            const fixed = rt.get(parsed.value, "fixedPeers");
            const old_fixed = if (fixed == .array) fixed else rt.get(parsed.value, "FixedPeers");
            if (old_fixed == .array) {
                if (old_fixed.array.items.len > 128) return error.InvalidPeerState;
                for (old_fixed.array.items) |p| try m.addRecord(rt.str(p));
                return;
            }
            return m.migrateMirror();
        }
        if (version != .integer or (version.integer != 1 and version.integer != 2)) return error.InvalidPeerState;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const options: std.json.ParseOptions = .{ .allocate = .alloc_always };
        const state = if (version.integer == 2)
            std.json.parseFromSliceLeaky(LoadedState(Blocked), a, bytes, options) catch return error.InvalidPeerState
        else blk: {
            const old = std.json.parseFromSliceLeaky(LoadedState(Label), a, bytes, options) catch return error.InvalidPeerState;
            if (old.blacklist.len > 4096) return error.InvalidPeerState;
            const blacklist = try a.alloc(Blocked, old.blacklist.len);
            for (old.blacklist, blacklist) |peer, *item| item.* = .{ .peer = peer, .reason = .unknown, .blockedMs = null };
            break :blk LoadedState(Blocked){ .version = 1, .settings = old.settings, .records = old.records, .blacklist = blacklist, .candidates = old.candidates };
        };
        if (state.records.len > 4096 or state.blacklist.len > 4096 or state.candidates.len > 4096) return error.InvalidPeerState;
        try validateSettings(state.settings);
        var unique = std.StringHashMap(void).init(rt.alloc);
        defer unique.deinit();
        var fixed: usize = 0;
        for (state.records) |*r| {
            r.configured = false;
            try normalizeLabel(&r.peer, try m.config.chain());
            if ((try unique.getOrPut(r.peer.text())).found_existing or (r.fixed and r.automatic) or r.last_win < 0 or r.fixed_since < 0 or r.selected < 0) return error.InvalidPeerState;
            if (r.fixed) fixed += 1;
        }
        if (fixed > 128) return error.InvalidPeerState;
        unique.clearRetainingCapacity();
        for (state.blacklist) |*b| {
            try normalizeLabel(&b.peer, try m.config.chain());
            if ((try unique.getOrPut(b.peer.text())).found_existing or (b.blockedMs orelse 0) < 0) return error.InvalidPeerState;
        }
        unique.clearRetainingCapacity();
        for (state.candidates) |*candidate| {
            try normalizeLabel(&candidate.peer, try m.config.chain());
            const endpoint = try p2p.Endpoint.parse(candidate.peer.text(), try m.config.chain());
            defer endpoint.deinit();
            const ip = std.Io.net.IpAddress.parse(endpoint.host, endpoint.port) catch return error.InvalidPeerState;
            const in_scope = if (m.config.p2p.regtest_discovery) p2p.loopbackIp(ip) else p2p.publicIp(ip);
            if (!in_scope or candidate.time_ms < 0 or (try unique.getOrPut(candidate.peer.text())).found_existing) return error.InvalidPeerState;
        }
        // Validate everything before modifying the running manager.
        try m.records.ensureUnusedCapacity(state.records.len);
        try m.blacklist.ensureUnusedCapacity(state.blacklist.len);
        try m.candidates.ensureUnusedCapacity(state.candidates.len);
        m.settings = state.settings;
        m.records.appendSliceAssumeCapacity(state.records);
        m.blacklist.appendSliceAssumeCapacity(state.blacklist);
        m.candidates.appendSliceAssumeCapacity(state.candidates);
        for (m.records.items) |*r| if (m.blacklisted(r.peer.text())) {
            r.fixed = false;
            r.automatic = false;
        };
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
        const bytes = rt.readFile(rt.alloc, m.mirror, 1024 * 1024) catch |err| {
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
        m.dirty = true;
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
        if (m.discovery_active) |p| p.stop();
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
        if (m.dirty or m.history_dirty) m.saveLocked() catch |err| rt.warn("peer state save failed", .{ .reason = @errorName(err) });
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
            .state = if (!m.available() or !m.settings.enabled) .disabled else if (m.discovery_running) .running else if (m.discovery_requested) .queued else .idle,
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
        if (!m.discovery_running) m.discovery_requested = true;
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
        const oldest = rt.now() - 30 * 86400000;
        for (m.candidates.items) |*entry| {
            const peer = entry.peer.text();
            if (std.ascii.findIgnoreCase(peer, page.search) == null) continue;
            if (total >= page.offset and items.items.len < page.limit) {
                const r = m.findRecord(peer) orelse &Record{ .peer = .{} };
                const state: @FieldType(CandidateRow, "state") = if (r.configured) .configured else if (r.fixed) .fixed else if (m.blacklisted(peer)) .blocked else if (r.automatic and m.settings.enabled) .automatic else if (entry.time_ms < oldest) .expired else if (!m.settings.enableIpv6 and std.mem.startsWith(u8, peer, "[")) .ipv6_disabled else .eligible;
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
        const r = try m.record(endpoint.text);
        r.fixed = true;
        r.automatic = false;
        r.fixed_since = rt.now();
        m.unblacklist(endpoint.text);
        m.saveLocked() catch |err| {
            backup.restore(m);
            return err;
        };
        m.applyRuntimeLocked();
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
        r.fixed = false;
        r.automatic = false;
        m.blacklistPeer(endpoint.text, .removed, rt.now()) catch |err| {
            backup.restore(m);
            return err;
        };
        m.saveLocked() catch |err| {
            backup.restore(m);
            return err;
        };
        m.applyRuntimeLocked();
        return true;
    }
    pub fn importPeers(m: *Manager, values: []const []const u8) !void {
        _ = try m.importCounted(values);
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
        var committed = false;
        errdefer if (!committed) backup.restore(m);
        var result: ImportResult = .{};
        var seen = std.StringHashMap(void).init(a);
        for (normalized) |text| {
            if ((try seen.getOrPut(text)).found_existing) {
                result.skippedDuplicate += 1;
                continue;
            }
            if (m.blacklisted(text)) {
                result.skippedBlocked += 1;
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
            result.added += 1;
        }
        if (result.added > 0) {
            try m.saveLocked();
            committed = true;
            m.applyRuntimeLocked();
        }
        return result;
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
        m.settings = settings;
        m.saveLocked() catch |err| {
            m.settings = old;
            return err;
        };
        if (!settings.enabled and old.enabled) {
            m.discovery_requested = false;
            m.discovery_generation +%= 1;
            if (m.discovery_active) |p| p.stop();
            m.discovery_wake.signal(rt.io);
        } else if (settings.enabled and (!old.enabled or settings.targetPeers > old.targetPeers or (settings.enableIpv6 and !old.enableIpv6))) {
            if (!old.enabled or !m.discovery_running) m.discovery_requested = true;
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
        const backup = try rt.alloc.dupe(Blocked, m.blacklist.items);
        defer rt.alloc.free(backup);
        if (index) |i| {
            _ = m.blacklist.orderedRemove(i);
        } else m.blacklist.clearRetainingCapacity();
        m.saveLocked() catch |err| {
            m.blacklist.clearRetainingCapacity();
            m.blacklist.appendSliceAssumeCapacity(backup);
            return err;
        };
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
        if (m.dirty) m.saveLocked() catch |err| {
            backup.restore(m);
            return err;
        };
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
        const Choice = struct { candidate: *const p2p.Candidate, wins: u64, last_win: i64 };
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var known = std.StringHashMap(*const Record).init(a);
        for (m.records.items) |*r| try known.put(r.peer.text(), r);
        var blocked = std.StringHashMap(void).init(a);
        for (m.blacklist.items) |*entry| try blocked.put(entry.peer.text(), {});
        var choices = rt.List(Choice).init(a);
        for (m.candidates.items) |*candidate| {
            const peer = candidate.peer.text();
            if (candidate.time_ms < now - 30 * 86400000 or blocked.contains(peer)) continue;
            if (!m.settings.enableIpv6 and std.mem.startsWith(u8, peer, "[")) continue;
            const r = known.get(peer) orelse &Record{ .peer = .{} };
            if (!r.fixed and !r.configured and !r.automatic) try choices.append(.{ .candidate = candidate, .wins = r.wins, .last_win = r.last_win });
        }
        std.mem.sort(Choice, choices.items, {}, struct {
            fn less(_: void, x: Choice, y: Choice) bool {
                if (x.wins != y.wins) return x.wins > y.wins;
                if (x.last_win != y.last_win) return x.last_win > y.last_win;
                if (x.candidate.time_ms != y.candidate.time_ms) return x.candidate.time_ms > y.candidate.time_ms;
                return std.mem.order(u8, x.candidate.peer.text(), y.candidate.peer.text()) == .lt;
            }
        }.less);
        for (choices.items[0..@min(choices.items.len, m.settings.targetPeers - selected)]) |choice| {
            const r = try m.record(choice.candidate.peer.text());
            r.automatic = true;
            r.selected = now;
            m.dirty = true;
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
                if (m.dirty or m.history_dirty or !m.healthy.load(.acquire)) {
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
            const remaining = next_start - rt.mono();
            if (remaining > 0) {
                m.discovery_wake.waitTimeout(rt.io, &m.gate.inner, rt.timeout(remaining)) catch {};
                continue;
            }
            const source = m.discoverySourceLocked(round);
            const generation = m.discovery_generation;
            m.discovery_requested = false;
            m.discovery_running = true;
            m.discovery_started_ms = rt.now();
            next_start = rt.mono() + discovery_interval_ms;
            round +%= 1;
            m.gate.unlock();
            const result = m.discoverFrom(source.text(), generation);
            m.gate.lock();
            m.discovery_running = false;
            if (generation != m.discovery_generation or m.stopped.load(.acquire)) {
                if (result) |found| rt.alloc.free(found) else |_| {}
                continue;
            }
            m.discovery_completed_ms = rt.now();
            m.discovery_added = 0;
            m.discovery_error = .{};
            const found = result catch |err| {
                m.discovery_error = Label.init(@errorName(err));
                rt.debugLog("p2p discovery failed", .{ .reason = @errorName(err), .peer = source.text() });
                continue;
            };
            defer rt.alloc.free(found);
            m.discovery_added = m.mergeCandidatesLocked(found) catch |err| {
                m.discovery_error = Label.init(@errorName(err));
                continue;
            };
            m.last_discovery = m.discovery_completed_ms;
            rt.debugLog("p2p discovery complete", .{ .added = m.discovery_added, .candidates = m.candidates.items.len, .peer = source.text() });
        }
    }
    fn discoverySourceLocked(m: *Manager, round: usize) Label {
        // Regtest must never fall back to the public network.
        if (m.config.p2p.regtest_discovery) return Label.init(m.config.p2p.discovery_seeds[round % m.config.p2p.discovery_seeds.len]);
        const index = round / 3;
        if (round % 3 == 1 and m.live.items.len > 0) return Label.init(m.live.items[index % m.live.items.len].endpoint.text);
        if (round % 3 == 2) {
            var eligible: usize = 0;
            const fresh = rt.now() - 30 * 86400000;
            for (m.candidates.items) |candidate| {
                if (candidate.time_ms >= fresh and !m.blacklisted(candidate.peer.text()) and (m.settings.enableIpv6 or !std.mem.startsWith(u8, candidate.peer.text(), "["))) eligible += 1;
            }
            if (eligible > 0) {
                var offset = index % eligible;
                for (m.candidates.items) |candidate| {
                    if (candidate.time_ms < fresh or m.blacklisted(candidate.peer.text()) or (!m.settings.enableIpv6 and std.mem.startsWith(u8, candidate.peer.text(), "["))) continue;
                    if (offset == 0) return candidate.peer;
                    offset -= 1;
                }
            }
        }
        if (m.config.p2p.discovery_seeds.len > 0) return Label.init(m.config.p2p.discovery_seeds[index % m.config.p2p.discovery_seeds.len]);
        return Label.init(seeds[index % seeds.len]);
    }
    fn discoverFrom(m: *Manager, source: []const u8, generation: u64) ![]p2p.Candidate {
        const endpoint = try p2p.Endpoint.parse(source, try m.config.chain());
        var peer = p2p.Peer.init(endpoint, try m.config.chain(), m.engine);
        defer peer.deinit();
        peer.local_discovery = m.config.p2p.regtest_discovery;
        m.gate.lock();
        if (generation != m.discovery_generation or m.stopped.load(.acquire)) {
            m.gate.unlock();
            return error.Canceled;
        }
        m.discovery_active = &peer;
        m.gate.unlock();
        defer {
            m.gate.lock();
            m.discovery_active = null;
            m.gate.unlock();
        }
        return peer.discover();
    }
    fn mergeCandidatesLocked(m: *Manager, found: []const p2p.Candidate) !usize {
        try m.candidates.ensureUnusedCapacity(found.len);
        var known = std.StringHashMap(usize).init(rt.alloc);
        defer known.deinit();
        try known.ensureTotalCapacity(@intCast(m.candidates.items.len + found.len));
        for (m.candidates.items, 0..) |*candidate, i| known.putAssumeCapacity(candidate.peer.text(), i);
        var added: usize = 0;
        for (found) |candidate| {
            if (known.get(candidate.peer.text())) |i| {
                const old = &m.candidates.items[i];
                if (old.time_ms < candidate.time_ms) {
                    old.time_ms = candidate.time_ms;
                    m.dirty = true;
                }
            } else {
                const i = m.candidates.items.len;
                m.candidates.appendAssumeCapacity(candidate);
                known.putAssumeCapacity(m.candidates.items[i].peer.text(), i);
                added += 1;
            }
        }
        if (m.candidates.items.len > 4096) {
            const retained = m.candidates.items[m.candidates.items.len - 4096 ..];
            std.mem.copyForwards(p2p.Candidate, m.candidates.items[0..4096], retained);
            m.candidates.shrinkRetainingCapacity(4096);
        }
        if (added > 0) m.dirty = true;
        return added;
    }
};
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
fn testPath(tmp: *const std.testing.TmpDir) ![]u8 {
    return std.fs.path.join(std.testing.allocator, &.{ ".zig-cache", "tmp", &tmp.sub_path });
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
    try std.testing.expect(!restored.records.items[3].configured);
}
test "automatic candidate selection respects blacklist expiry IPv6 target and exhaustion" {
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
    try std.testing.expectEqual(@as(usize, 1), m.autoCount());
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
    try std.testing.expect(m.blacklisted("9.9.9.9:8333"));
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
    const primary = m.path;
    const blocked = try std.fs.path.join(rt.alloc, &.{ path, "no-parent", "state.json" });
    defer rt.alloc.free(blocked);
    m.path = blocked;
    const result = m.add("8.8.8.8:8333");
    try std.testing.expect(if (result) |_| false else |_| true);
    try std.testing.expect(m.blacklisted("8.8.8.8:8333") and !(try m.record("8.8.8.8:8333")).fixed);
    const clear = m.clearBlacklist(null);
    try std.testing.expect(if (clear) |_| false else |_| true);
    try std.testing.expect(m.blacklisted("8.8.8.8:8333"));
    m.path = primary;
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
    try m.importPeers(&.{ "NODE.EXAMPLE:8333", "node.example:8333" });
    try std.testing.expectEqual(@as(usize, 2), m.fixedCount());
    try m.importPeers(&.{ "8.8.8.8:8333", "node.example:8333" });
    try std.testing.expectEqual(@as(i64, 12345), (try m.record("8.8.8.8:8333")).fixed_since);
    try std.testing.expectEqual(@as(u64, 7), (try m.record("8.8.8.8:8333")).wins);
    try m.add("9.9.9.9:8333");
    try std.testing.expect(try m.remove("9.9.9.9:8333"));
    try m.importPeers(&.{"9.9.9.9:8333"});
    try std.testing.expect(m.blacklisted("9.9.9.9:8333") and !(try m.record("9.9.9.9:8333")).fixed);
    const bad_import = m.importPeers(&.{ "1.1.1.1:8333", "http://invalid/path" });
    try std.testing.expect(if (bad_import) |_| false else |_| true);
    try std.testing.expectEqual(@as(usize, 2), m.fixedCount());
    try std.testing.expect((try m.record("8.8.8.8:8333")).fixed);
    var broken = Record{ .peer = Label.init("8.8.8.8:8333"), .fixed = true };
    broken.peer.len = 257;
    const bytes = try rt.json(rt.alloc, State{ .settings = .{}, .records = &.{broken}, .blacklist = &.{}, .candidates = &.{} });
    defer rt.alloc.free(bytes);
    try rt.atomicFile(m.path, bytes);
    var restored = try Manager.init(&c, &e);
    defer restored.deinit();
    try std.testing.expectError(error.InvalidPeerState, restored.load());
    try std.testing.expectEqual(@as(usize, 0), restored.records.items.len);
    try rt.atomicFile(m.path, "{\"version\":999}");
    try std.testing.expectError(error.InvalidPeerState, restored.load());
    try m.importPeers(&.{"1.1.1.1:8333"});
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
    const primary = m.path;
    const blocked = try std.fs.path.join(rt.alloc, &.{ path, "missing", "state.json" });
    defer rt.alloc.free(blocked);
    m.path = blocked;
    const failed = m.importPeers(&.{"1.1.1.1:8333"});
    try std.testing.expect(if (failed) |_| false else |_| true);
    try std.testing.expectEqual(@as(usize, 1), m.fixedCount());
    try std.testing.expect(!m.blacklisted("8.8.8.8:8333"));
    m.path = primary;
    for (0..127) |i| {
        var text: [64]u8 = undefined;
        const peer = try std.fmt.bufPrint(&text, "127.0.0.1:{d}", .{10000 + i});
        try m.addRecord(peer);
    }
    try m.importPeers(&.{ "8.8.8.8:8333", "8.8.8.8:8333" });
    try std.testing.expectError(error.FixedPeerLimit, m.importPeers(&.{"1.1.1.1:8333"}));
    try std.testing.expectEqual(@as(usize, 128), m.fixedCount());
}

test "discovery rotates learned public candidates and keeps regtest isolated" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    var c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.candidates.append(.{ .peer = Label.init("8.8.8.8:8333"), .time_ms = rt.now() });
    try std.testing.expectEqualStrings(seeds[0], m.discoverySourceLocked(0).text());
    try std.testing.expectEqualStrings("8.8.8.8:8333", m.discoverySourceLocked(2).text());
    try m.blacklistPeer("8.8.8.8:8333", .removed, rt.now());
    try std.testing.expect(!std.mem.eql(u8, "8.8.8.8:8333", m.discoverySourceLocked(2).text()));
    c.p2p.regtest_discovery = true;
    c.p2p.discovery_seeds = &.{"127.0.0.1:18444"};
    for (0..6) |round| try std.testing.expectEqualStrings("127.0.0.1:18444", m.discoverySourceLocked(round).text());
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
