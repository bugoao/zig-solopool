const std = @import("std");
const rt = @import("runtime.zig");
const p2p = @import("p2p.zig");
const Config = @import("config.zig").Config;
const Engine = @import("engine.zig").Engine;
const Label = @import("metrics.zig").Label;

pub const Settings = struct { enabled: bool = true, targetPeers: u16 = 30, inactiveHours: u16 = 24, enableIpv6: bool = false, fixedInactiveHours: u16 = 24 };
const Record = struct { peer: Label, fixed: bool = false, automatic: bool = false, configured: bool = false, wins: u64 = 0, last_win: i64 = 0, fixed_since: i64 = 0, selected: i64 = 0 };
const State = struct { version: u32 = 1, settings: Settings, records: []const Record, blacklist: []const Label, candidates: []const p2p.Candidate };
const LoadedState = struct { version: u32, settings: Settings, records: []Record, blacklist: []Label, candidates: []p2p.Candidate };
const seeds = [_][]const u8{ "seed.bitcoin.sipa.be:8333", "dnsseed.bluematt.me:8333", "seed.bitcoin.jonasschnelli.ch:8333", "seed.bitcoin.sprovoost.nl:8333", "dnsseed.emzy.de:8333", "seed.bitcoin.wiz.biz:8333" };

pub const Manager = struct {
    config: *const Config,
    engine: *Engine,
    gate: rt.Mutex = .{},
    settings: Settings,
    records: rt.List(Record),
    blacklist: rt.List(Label),
    candidates: rt.List(p2p.Candidate),
    live: rt.List(*p2p.Peer),
    thread: ?std.Thread = null,
    discovery_thread: ?std.Thread = null,
    discovery_active: ?*p2p.Peer = null,
    stopped: std.atomic.Value(bool) = .init(false),
    healthy: std.atomic.Value(bool) = .init(true),
    path: []const u8,
    mirror: []const u8,
    last_discovery: i64 = 0,
    last_error: Label = .{},
    dirty: bool = false,

    const Backup = struct {
        records: []Record,
        blacklist: []Label,
        settings: Settings,
        dirty: bool,
        fn capture(m: *Manager, a: std.mem.Allocator) !Backup {
            return .{ .records = try a.dupe(Record, m.records.items), .blacklist = try a.dupe(Label, m.blacklist.items), .settings = m.settings, .dirty = m.dirty };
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
        return .{ .config = c, .engine = e, .path = path, .mirror = mirror, .settings = .{ .enabled = c.p2p.auto_enabled, .targetPeers = c.p2p.target_peers, .inactiveHours = c.p2p.inactive_hours, .fixedInactiveHours = c.p2p.fixed_inactive_hours, .enableIpv6 = c.p2p.enable_ipv6 }, .records = rt.List(Record).init(rt.alloc), .blacklist = rt.List(Label).init(rt.alloc), .candidates = rt.List(p2p.Candidate).init(rt.alloc), .live = rt.List(*p2p.Peer).init(rt.alloc) };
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
        rt.alloc.free(m.path);
        rt.alloc.free(m.mirror);
    }
    pub fn available(m: *Manager) bool {
        const chain = m.config.chain() catch return false;
        return m.config.p2p.enabled and m.config.api.p2p_fast_peer_uuid != null and (chain == .mainnet or (chain == .regtest and m.config.p2p.regtest_discovery and m.config.p2p.discovery_seeds.len > 0));
    }
    fn record(m: *Manager, peer: []const u8) !*Record {
        for (m.records.items) |*r| if (std.mem.eql(u8, r.peer.text(), peer)) return r;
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
    fn blacklisted(m: *Manager, text: []const u8) bool {
        for (m.blacklist.items) |b| if (std.mem.eql(u8, b.text(), text)) return true;
        return false;
    }
    fn blacklistPeer(m: *Manager, text: []const u8) !void {
        if (m.blacklisted(text)) return;
        if (m.blacklist.items.len >= 4096) _ = m.blacklist.orderedRemove(0);
        try m.blacklist.append(Label.init(text));
    }
    fn unblacklist(m: *Manager, text: []const u8) void {
        for (m.blacklist.items, 0..) |b, i| {
            if (std.mem.eql(u8, b.text(), text)) {
                _ = m.blacklist.orderedRemove(i);
                return;
            }
        }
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
        for (m.live.items) |p| {
            const r = m.record(p.endpoint.text) catch continue;
            p.mutex.lock();
            r.wins = @max(r.wins, p.wins);
            r.last_win = @max(r.last_win, p.last_win);
            p.mutex.unlock();
        }
    }
    fn saveLocked(m: *Manager) !void {
        m.syncLocked();
        const bytes = try rt.json(rt.alloc, State{ .settings = m.settings, .records = m.records.items, .blacklist = m.blacklist.items, .candidates = m.candidates.items });
        defer rt.alloc.free(bytes);
        const fixed = try m.exportLocked(rt.alloc);
        defer {
            for (fixed) |p| rt.alloc.free(p);
            rt.alloc.free(fixed);
        }
        const mirror = try rt.json(rt.alloc, fixed);
        defer rt.alloc.free(mirror);
        // One authoritative rename commits settings, membership and history.
        // A failed export mirror must not roll back an already committed state.
        try rt.atomicFile(m.path, bytes);
        rt.atomicFile(m.mirror, mirror) catch |err| rt.warn("peer mirror save failed", .{ .reason = @errorName(err) });
        m.dirty = false;
        m.healthy.store(true, .release);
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
        if (version != .integer or version.integer != 1) return error.InvalidPeerState;
        var state = try std.json.parseFromSlice(LoadedState, rt.alloc, bytes, .{ .allocate = .alloc_always });
        defer state.deinit();
        if (state.value.records.len > 4096 or state.value.blacklist.len > 4096 or state.value.candidates.len > 4096) return error.InvalidPeerState;
        try validateSettings(state.value.settings);
        var unique = std.StringHashMap(void).init(rt.alloc);
        defer unique.deinit();
        var fixed: usize = 0;
        for (state.value.records) |*r| {
            r.configured = false;
            try normalizeLabel(&r.peer, try m.config.chain());
            if ((try unique.getOrPut(r.peer.text())).found_existing or (r.fixed and r.automatic) or r.last_win < 0 or r.fixed_since < 0 or r.selected < 0) return error.InvalidPeerState;
            if (r.fixed) fixed += 1;
        }
        if (fixed > 128) return error.InvalidPeerState;
        unique.clearRetainingCapacity();
        for (state.value.blacklist) |*b| {
            try normalizeLabel(b, try m.config.chain());
            if ((try unique.getOrPut(b.text())).found_existing) return error.InvalidPeerState;
        }
        unique.clearRetainingCapacity();
        for (state.value.candidates) |*candidate| {
            try normalizeLabel(&candidate.peer, try m.config.chain());
            const endpoint = try p2p.Endpoint.parse(candidate.peer.text(), try m.config.chain());
            defer endpoint.deinit();
            const ip = std.Io.net.IpAddress.parse(endpoint.host, endpoint.port) catch return error.InvalidPeerState;
            const in_scope = if (m.config.p2p.regtest_discovery) p2p.loopbackIp(ip) else p2p.publicIp(ip);
            if (!in_scope or candidate.time_ms < 0 or (try unique.getOrPut(candidate.peer.text())).found_existing) return error.InvalidPeerState;
        }
        // Validate everything before modifying the running manager.
        try m.records.ensureUnusedCapacity(state.value.records.len);
        try m.blacklist.ensureUnusedCapacity(state.value.blacklist.len);
        try m.candidates.ensureUnusedCapacity(state.value.candidates.len);
        m.settings = state.value.settings;
        try m.records.appendSlice(state.value.records);
        try m.blacklist.appendSlice(state.value.blacklist);
        try m.candidates.appendSlice(state.value.candidates);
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
            if (m.config.p2p.enabled) rt.log("p2p fast configured peer enabled", .{ .peer = endpoint.text });
        }
        try m.tickLocked();
        try m.saveLocked();
        if (m.config.p2p.enabled) {
            m.thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, loop, .{m});
            m.discovery_thread = try std.Thread.spawn(.{ .stack_size = 1024 * 1024 }, discoveryLoop, .{m});
        }
    }
    pub fn stop(m: *Manager) void {
        m.stopped.store(true, .release);
        m.gate.lock();
        for (m.live.items) |p| p.stop();
        if (m.discovery_active) |p| p.stop();
        m.gate.unlock();
        if (m.thread) |thread| {
            thread.join();
            m.thread = null;
        }
        if (m.discovery_thread) |thread| {
            thread.join();
            m.discovery_thread = null;
        }
        m.gate.lock();
        defer m.gate.unlock();
        for (m.live.items) |p| p.join();
        m.saveLocked() catch |err| rt.warn("peer state save failed", .{ .reason = @errorName(err) });
    }
    pub fn snapshots(m: *Manager, a: std.mem.Allocator) ![]p2p.Snapshot {
        m.gate.lock();
        defer m.gate.unlock();
        const out = try a.alloc(p2p.Snapshot, m.live.items.len);
        for (m.live.items, 0..) |p, i| out[i] = try p.snapshot(a);
        std.mem.sort(p2p.Snapshot, out, {}, struct {
            fn less(_: void, x: p2p.Snapshot, y: p2p.Snapshot) bool {
                return x.fastBlockCount > y.fastBlockCount;
            }
        }.less);
        for (out, 0..) |*p, i| p.fastRank = i + 1;
        return out;
    }
    pub fn publicStatus(m: *Manager) struct { enabled: bool, healthy: bool, connectedPeers: usize, totalPeers: usize } {
        m.gate.lock();
        defer m.gate.unlock();
        var active: usize = 0;
        for (m.live.items) |p| {
            p.mutex.lock();
            if (std.mem.eql(u8, p.state.text(), "ready")) active += 1;
            p.mutex.unlock();
        }
        return .{ .enabled = m.config.p2p.enabled, .healthy = m.healthy.load(.acquire), .connectedPeers = active, .totalPeers = m.live.items.len };
    }
    pub fn status(m: *Manager, a: std.mem.Allocator) !struct { settings: Settings, available: bool, activePeers: usize, blacklistedPeers: usize, blacklistedPeerSample: []const []const u8, candidatePeers: usize, lastDiscoveryMs: i64, lastError: []const u8 } {
        m.gate.lock();
        defer m.gate.unlock();
        const sample = try a.alloc([]const u8, @min(32, m.blacklist.items.len));
        for (sample, 0..) |*s, i| s.* = try a.dupe(u8, m.blacklist.items[i].text());
        var active: usize = 0;
        for (m.live.items) |p| {
            p.mutex.lock();
            if (std.mem.eql(u8, p.state.text(), "ready")) active += 1;
            p.mutex.unlock();
        }
        return .{ .settings = m.settings, .available = m.available(), .activePeers = active, .blacklistedPeers = m.blacklist.items.len, .blacklistedPeerSample = sample, .candidatePeers = m.candidates.items.len, .lastDiscoveryMs = m.last_discovery, .lastError = try a.dupe(u8, m.last_error.text()) };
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
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        const r = try m.record(endpoint.text);
        if (!r.fixed and m.fixedCount() >= 128) return error.FixedPeerLimit;
        r.fixed = true;
        r.automatic = false;
        r.fixed_since = rt.now();
        m.unblacklist(endpoint.text);
        m.saveLocked() catch |err| {
            backup.restore(m);
            return err;
        };
        try m.reconcileLocked();
    }
    pub fn remove(m: *Manager, text: []const u8) !bool {
        const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
        defer endpoint.deinit();
        m.gate.lock();
        defer m.gate.unlock();
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const backup = try Backup.capture(m, arena.allocator());
        const r = try m.record(endpoint.text);
        if (r.configured) return error.ConfiguredPeerCannotBeRemoved;
        if (!r.fixed and !r.automatic) return false;
        r.fixed = false;
        r.automatic = false;
        m.blacklistPeer(endpoint.text) catch |err| {
            backup.restore(m);
            return err;
        };
        m.saveLocked() catch |err| {
            backup.restore(m);
            return err;
        };
        try m.reconcileLocked();
        return true;
    }
    pub fn importPeers(m: *Manager, values: []const []const u8) !void {
        if (values.len > 128) return error.FixedPeerLimit;
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const normalized = try a.alloc([]const u8, values.len);
        for (values, 0..) |text, i| {
            const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
            defer endpoint.deinit();
            normalized[i] = try a.dupe(u8, endpoint.text);
            for (normalized[0..i]) |old| if (std.mem.eql(u8, old, normalized[i])) return error.DuplicatePeer;
        }
        m.gate.lock();
        defer m.gate.unlock();
        const backup = try Backup.capture(m, a);
        var committed = false;
        errdefer if (!committed) backup.restore(m);
        for (m.records.items) |*r| if (r.fixed) {
            r.fixed = false;
            var retained = r.configured;
            for (normalized) |text| if (std.mem.eql(u8, r.peer.text(), text)) {
                retained = true;
                break;
            };
            if (!retained) try m.blacklistPeer(r.peer.text());
        };
        for (normalized) |text| {
            try m.addRecord(text);
            m.unblacklist(text);
        }
        try m.saveLocked();
        committed = true;
        try m.reconcileLocked();
    }
    pub fn update(m: *Manager, settings: Settings) !void {
        try validateSettings(settings);
        m.gate.lock();
        defer m.gate.unlock();
        const old = m.settings;
        m.settings = settings;
        m.saveLocked() catch |err| {
            m.settings = old;
            return err;
        };
        try m.tickLocked();
    }
    pub fn clearBlacklist(m: *Manager) !void {
        m.gate.lock();
        defer m.gate.unlock();
        const backup = try rt.alloc.dupe(Label, m.blacklist.items);
        defer rt.alloc.free(backup);
        m.blacklist.clearRetainingCapacity();
        m.saveLocked() catch |err| {
            m.blacklist.appendSliceAssumeCapacity(backup);
            return err;
        };
    }
    pub fn probe(m: *Manager, text: []const u8) !f64 {
        const endpoint = try p2p.Endpoint.parse(text, try m.config.chain());
        defer endpoint.deinit();
        var best: i64 = std.math.maxInt(i64);
        for (0..3) |_| {
            const started = rt.mono();
            const stream = rt.connect(endpoint.host, endpoint.port, 3000) catch continue;
            best = @min(best, rt.mono() - started);
            rt.close(stream);
        }
        if (best == std.math.maxInt(i64)) return error.PeerUnreachable;
        return @floatFromInt(best);
    }
    fn reconcileLocked(m: *Manager) !void {
        var i: usize = 0;
        while (i < m.live.items.len) {
            const p = m.live.items[i];
            const r = try m.record(p.endpoint.text);
            const wanted = m.config.p2p.enabled and (r.fixed or r.configured or (r.automatic and m.available() and m.settings.enabled));
            if (!wanted) {
                p.stop();
                p.join();
                p.deinit();
                rt.alloc.destroy(p);
                _ = m.live.orderedRemove(i);
            } else {
                p.mutex.lock();
                p.fixed = r.fixed;
                p.automatic = r.automatic;
                p.configured = r.configured;
                p.fixed_since = r.fixed_since;
                p.mutex.unlock();
                i += 1;
            }
        }
        if (!m.config.p2p.enabled or m.stopped.load(.acquire)) return;
        for (m.records.items) |r| {
            if (!r.fixed and !r.configured and !(r.automatic and m.available() and m.settings.enabled)) continue;
            var exists = false;
            for (m.live.items) |p| if (std.mem.eql(u8, p.endpoint.text, r.peer.text())) {
                exists = true;
                break;
            };
            if (exists) continue;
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
            try m.live.ensureUnusedCapacity(1);
            try p.start();
            m.live.appendAssumeCapacity(p);
        }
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
        try m.reconcileLocked();
    }
    fn policyLocked(m: *Manager, now: i64, select_auto: bool) !void {
        for (m.records.items) |*r| {
            if (r.automatic and r.wins > 0 and m.fixedCount() < 128) {
                r.automatic = false;
                r.fixed = true;
                r.fixed_since = now;
                m.dirty = true;
            }
            if (r.fixed and !r.configured and now - @max(r.fixed_since, r.last_win) >= @as(i64, m.settings.fixedInactiveHours) * 3600000) {
                r.fixed = false;
                try m.blacklistPeer(r.peer.text());
                m.dirty = true;
            }
            if (r.automatic and now - @max(r.selected, r.last_win) >= @as(i64, m.settings.inactiveHours) * 3600000) {
                r.automatic = false;
                try m.blacklistPeer(r.peer.text());
                m.dirty = true;
            }
        }
        var auto_count: usize = 0;
        for (m.records.items) |*r| if (r.automatic) {
            const ipv6 = std.mem.startsWith(u8, r.peer.text(), "[");
            if (auto_count >= m.settings.targetPeers or (!m.settings.enableIpv6 and ipv6)) {
                r.automatic = false;
                m.dirty = true;
            } else auto_count += 1;
        };
        if (select_auto) {
            std.mem.sort(p2p.Candidate, m.candidates.items, {}, struct {
                fn less(_: void, x: p2p.Candidate, y: p2p.Candidate) bool {
                    return if (x.time_ms == y.time_ms) std.mem.order(u8, x.peer.text(), y.peer.text()) == .lt else x.time_ms > y.time_ms;
                }
            }.less);
            for (m.candidates.items) |candidate| {
                if (m.autoCount() >= m.settings.targetPeers) break;
                if (m.blacklisted(candidate.peer.text()) or candidate.time_ms < now - 30 * 86400000) continue;
                if (!m.settings.enableIpv6 and std.mem.startsWith(u8, candidate.peer.text(), "[")) continue;
                const r = try m.record(candidate.peer.text());
                if (r.fixed or r.configured or r.automatic) continue;
                r.automatic = true;
                r.selected = now;
                m.dirty = true;
            }
        }
    }
    fn loop(m: *Manager) void {
        var last_save = rt.mono();
        while (!m.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            m.gate.lock();
            m.tickLocked() catch |err| {
                m.last_error = Label.init(@errorName(err));
                m.healthy.store(false, .release);
            };
            if (m.dirty or rt.mono() - last_save > 10000) {
                m.saveLocked() catch |err| {
                    m.last_error = Label.init(@errorName(err));
                    m.healthy.store(false, .release);
                };
                last_save = rt.mono();
            }
            m.gate.unlock();
            for (0..10) |_| {
                if (m.stopped.load(.acquire) or rt.stopping.load(.acquire)) break;
                rt.sleep(100);
            }
        }
    }
    fn discoveryLoop(m: *Manager) void {
        var round: usize = 0;
        while (!m.stopped.load(.acquire) and !rt.stopping.load(.acquire)) {
            m.gate.lock();
            const enabled = m.available() and m.settings.enabled;
            var source: Label = .{};
            if (enabled) {
                if (m.config.p2p.discovery_seeds.len > 0) source = Label.init(m.config.p2p.discovery_seeds[round % m.config.p2p.discovery_seeds.len]) else if (round % 2 == 0 and m.live.items.len > 0) source = Label.init(m.live.items[(round / 2) % m.live.items.len].endpoint.text) else source = Label.init(seeds[(round / 2) % seeds.len]);
            }
            m.gate.unlock();
            if (enabled) {
                m.discoverFrom(source.text()) catch |err| {
                    m.gate.lock();
                    m.last_error = Label.init(@errorName(err));
                    m.gate.unlock();
                };
                round += 1;
            }
            for (0..200) |_| {
                if (m.stopped.load(.acquire) or rt.stopping.load(.acquire)) break;
                rt.sleep(100);
            }
        }
    }
    fn discoverFrom(m: *Manager, source: []const u8) !void {
        const endpoint = try p2p.Endpoint.parse(source, try m.config.chain());
        var peer = p2p.Peer.init(endpoint, try m.config.chain(), m.engine);
        defer peer.deinit();
        peer.local_discovery = m.config.p2p.regtest_discovery;
        m.gate.lock();
        m.discovery_active = &peer;
        m.gate.unlock();
        defer {
            m.gate.lock();
            m.discovery_active = null;
            m.gate.unlock();
        }
        const found = try peer.discover();
        defer rt.alloc.free(found);
        m.gate.lock();
        defer m.gate.unlock();
        for (found) |candidate| {
            var exists = false;
            for (m.candidates.items) |*old| {
                if (std.mem.eql(u8, old.peer.text(), candidate.peer.text())) {
                    old.time_ms = @max(old.time_ms, candidate.time_ms);
                    exists = true;
                    break;
                }
            }
            if (!exists) {
                if (m.candidates.items.len >= 4096) _ = m.candidates.orderedRemove(0);
                try m.candidates.append(candidate);
            }
        }
        m.last_discovery = rt.now();
        m.dirty = true;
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
    try m.blacklistPeer("8.8.8.8:8333");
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
    const clear = m.clearBlacklist();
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
test "invalid peer snapshots and duplicate imports do not partially modify state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testPath(&tmp);
    defer rt.alloc.free(path);
    const c = testConfig(path);
    var e: Engine = undefined;
    var m = try Manager.init(&c, &e);
    defer m.deinit();
    try m.add("8.8.8.8:8333");
    try std.testing.expectError(error.DuplicatePeer, m.importPeers(&.{ "NODE.EXAMPLE:8333", "node.example:8333" }));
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
    try rt.atomicFile(m.path, "{\"version\":2}");
    try std.testing.expectError(error.InvalidPeerState, restored.load());
    try m.importPeers(&.{"1.1.1.1:8333"});
    try std.testing.expect(m.blacklisted("8.8.8.8:8333") and (try m.record("1.1.1.1:8333")).fixed);
}
