const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Label = @import("metrics.zig").Label;

const Event = struct { hash: btc.Hash, height: u32, peer: Label, timestamp_ms: i64, fast: bool, confirmed: bool };
const Pending = struct { hash: btc.Hash, peer: Label, timestamp_ms: i64 };
pub const EventDto = struct { hash: []const u8, height: u32, peerId: []const u8, peer: ?[]const u8, timestampMs: i64, fast: bool, confirmed: bool };

/// Bounded, in-memory announcements. The first source and receipt time survive
/// repeated headers/cmpctblock messages; Core confirmation only updates status.
pub const Feed = struct {
    mutex: rt.Mutex = .{},
    salt: [32]u8 = undefined,
    events: [64]Event = undefined,
    count: usize = 0,
    next: usize = 0,
    pending: [64]Pending = undefined,
    pending_count: usize = 0,
    pending_next: usize = 0,

    // A valid PoW header can arrive before GBT knows its parent. Keep it private
    // until a trusted template adopts that hash, preserving the receipt time.
    pub fn remember(f: *Feed, hash: btc.Hash, peer: []const u8) void {
        f.mutex.lock();
        defer f.mutex.unlock();
        for (f.events[0..f.count]) |event| if (std.mem.eql(u8, &event.hash, &hash)) return;
        for (f.pending[0..f.pending_count]) |event| if (std.mem.eql(u8, &event.hash, &hash)) return;
        f.pending[f.pending_next] = .{ .hash = hash, .peer = Label.init(peer), .timestamp_ms = rt.now() };
        f.pending_next = (f.pending_next + 1) % f.pending.len;
        f.pending_count = @min(f.pending_count + 1, f.pending.len);
    }

    pub fn contains(f: *Feed, hash: btc.Hash) bool {
        f.mutex.lock();
        defer f.mutex.unlock();
        for (f.events[0..f.count]) |event| if (std.mem.eql(u8, &event.hash, &hash)) return true;
        return false;
    }

    pub fn peerId(f: *const Feed, a: std.mem.Allocator, peer: []const u8) ![]u8 {
        var sha = std.crypto.hash.sha2.Sha256.init(.{});
        sha.update(&f.salt);
        sha.update(peer);
        var digest: btc.Hash = undefined;
        sha.final(&digest);
        return btc.hex(a, digest[0..6]);
    }
    pub fn record(f: *Feed, hash: btc.Hash, height: u32, peer: []const u8, fast: bool, confirmed: bool) void {
        f.mutex.lock();
        defer f.mutex.unlock();
        f.recordLocked(hash, height, peer, fast, confirmed);
    }
    fn recordLocked(f: *Feed, hash: btc.Hash, height: u32, peer: []const u8, fast: bool, confirmed: bool) void {
        for (f.events[0..f.count]) |*event| {
            if (std.mem.eql(u8, &event.hash, &hash)) {
                event.confirmed = event.confirmed or confirmed;
                return;
            }
        }
        var source = Label.init(peer);
        var received = rt.now();
        for (f.pending[0..f.pending_count]) |event| if (std.mem.eql(u8, &event.hash, &hash)) {
            source = event.peer;
            received = event.timestamp_ms;
            break;
        };
        f.events[f.next] = .{ .hash = hash, .height = height, .peer = source, .timestamp_ms = received, .fast = fast, .confirmed = confirmed };
        f.next = (f.next + 1) % f.events.len;
        f.count = @min(f.count + 1, f.events.len);
    }
    pub fn confirm(f: *Feed, hash: btc.Hash, height: u32) void {
        f.mutex.lock();
        defer f.mutex.unlock();
        for (f.events[0..f.count]) |*event| {
            if (std.mem.eql(u8, &event.hash, &hash)) {
                event.confirmed = true;
                event.height = height;
                return;
            }
        }
        for (f.pending[0..f.pending_count]) |event| if (std.mem.eql(u8, &event.hash, &hash)) {
            f.recordLocked(hash, height, event.peer.text(), false, true);
            return;
        };
    }
    pub fn snapshot(f: *Feed, a: std.mem.Allocator, addresses: bool, limit: usize) ![]EventDto {
        f.mutex.lock();
        defer f.mutex.unlock();
        var ordered: [64]Event = undefined;
        @memcpy(ordered[0..f.count], f.events[0..f.count]);
        std.mem.sort(Event, ordered[0..f.count], {}, struct {
            fn less(_: void, x: Event, y: Event) bool {
                return if (x.timestamp_ms == y.timestamp_ms) x.height > y.height else x.timestamp_ms > y.timestamp_ms;
            }
        }.less);
        const out = try a.alloc(EventDto, @min(f.count, limit));
        for (out, 0..) |*item, i| {
            const event = &ordered[i];
            item.* = .{ .hash = try btc.display(a, event.hash), .height = event.height, .peerId = try f.peerId(a, event.peer.text()), .peer = if (addresses) try a.dupe(u8, event.peer.text()) else null, .timestampMs = event.timestamp_ms, .fast = event.fast, .confirmed = event.confirmed };
        }
        return out;
    }
};
