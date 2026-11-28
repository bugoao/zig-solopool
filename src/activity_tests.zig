const std = @import("std");
const rt = @import("runtime.zig");
const Feed = @import("activity.zig").Feed;

test "announcement duplicates keep first peer and time while Core confirms" {
    rt.io = std.testing.io;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var feed: Feed = .{ .salt = @splat(7) };
    feed.record(@splat(1), 100, "private-node.invalid:8333", true, false);
    const first = (try feed.snapshot(a, false, 8))[0];
    feed.record(@splat(1), 100, "other-node.invalid:8333", false, true);
    const public = try feed.snapshot(a, false, 8);
    try std.testing.expectEqual(@as(usize, 1), public.len);
    try std.testing.expectEqualStrings(first.peerId, public[0].peerId);
    try std.testing.expectEqual(first.timestampMs, public[0].timestampMs);
    try std.testing.expect(public[0].peer == null and public[0].confirmed and public[0].fast);
    const encoded = try rt.json(a, public);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "private-node") == null);
    const private = try feed.snapshot(a, true, 8);
    try std.testing.expectEqualStrings("private-node.invalid:8333", private[0].peer.?);
    var other_process: Feed = .{ .salt = @splat(8) };
    const other_id = try other_process.peerId(a, "private-node.invalid:8333");
    try std.testing.expect(!std.mem.eql(u8, first.peerId, other_id));
}

test "activity retention is bounded and newest announcements come first" {
    rt.io = std.testing.io;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var feed: Feed = .{ .salt = @splat(0) };
    for (0..70) |i| feed.record(@splat(@intCast(i)), @intCast(i), "peer", false, false);
    feed.confirm(@splat(69), 69);
    const events = try feed.snapshot(a, false, 100);
    try std.testing.expectEqual(@as(usize, 64), events.len);
    try std.testing.expectEqual(@as(u32, 69), events[0].height);
    try std.testing.expectEqual(@as(u32, 6), events[63].height);
    try std.testing.expect(events[0].confirmed);
    try std.testing.expectEqual(@as(usize, 8), (try feed.snapshot(a, false, 8)).len);
}

test "header received ahead of authoritative parent stays private until Core adopts it" {
    rt.io = std.testing.io;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var feed: Feed = .{ .salt = @splat(2) };
    feed.remember(@splat(1), "first-peer.invalid:8333");
    feed.remember(@splat(1), "later-peer.invalid:8333");
    const received = feed.pending[0].timestamp_ms;
    try std.testing.expectEqual(@as(usize, 0), (try feed.snapshot(a, false, 8)).len);
    feed.confirm(@splat(1), 104);
    const confirmed = try feed.snapshot(a, true, 8);
    try std.testing.expectEqual(@as(usize, 1), confirmed.len);
    try std.testing.expectEqualStrings("first-peer.invalid:8333", confirmed[0].peer.?);
    try std.testing.expectEqual(received, confirmed[0].timestampMs);
    try std.testing.expect(confirmed[0].confirmed);
}
