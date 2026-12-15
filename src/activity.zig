const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Label = @import("metrics.zig").Label;
const p2p = @import("p2p.zig");

const Event = struct { hash: btc.Hash, height: u32, peer: Label, timestamp_ms: i64, fast: bool, confirmed: bool };
const Pending = struct { hash: btc.Hash, peer: Label, timestamp_ms: i64 };
pub const EventDto = struct { hash: []const u8, height: u32, peerId: []const u8, peer: ?[]const u8, timestampMs: i64, fast: bool, confirmed: bool };
pub const Visibility = enum { public, management };

fn publicEndpoint(peer: []const u8) bool {
    const ip = std.Io.net.IpAddress.parseLiteral(peer) catch return false;
    if (ip.getPort() == 0 or !p2p.publicIp(ip)) return false;
    return switch (ip) {
        .ip4 => |address| !std.mem.eql(u8, address.bytes[0..3], &.{ 192, 88, 99 }),
        .ip6 => |address| blk: {
            const b = address.bytes;
            // Special-purpose, transition and documentation ranges within 2000::/3.
            break :blk !(b[0] == 0x20 and ((b[1] == 1 and b[2] < 2) or b[1] == 2) or
                b[0] == 0x3f and b[1] == 0xff and b[2] & 0xf0 == 0);
        },
    };
}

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
    pub fn snapshot(f: *Feed, a: std.mem.Allocator, visibility: Visibility, limit: usize) ![]EventDto {
        f.mutex.lock();
        const count = f.count;
        var ordered: [64]Event = undefined;
        @memcpy(ordered[0..count], f.events[0..count]);
        f.mutex.unlock();
        std.mem.sort(Event, ordered[0..count], {}, struct {
            fn less(_: void, x: Event, y: Event) bool {
                return if (x.timestamp_ms == y.timestamp_ms) x.height > y.height else x.timestamp_ms > y.timestamp_ms;
            }
        }.less);
        const out = try a.alloc(EventDto, @min(count, limit));
        for (out, 0..) |*item, i| {
            const event = &ordered[i];
            const peer = event.peer.text();
            item.* = .{ .hash = try btc.display(a, event.hash), .height = event.height, .peerId = try f.peerId(a, peer), .peer = if (visibility == .management or publicEndpoint(peer)) try a.dupe(u8, peer) else null, .timestampMs = event.timestamp_ms, .fast = event.fast, .confirmed = event.confirmed };
        }
        return out;
    }
};
