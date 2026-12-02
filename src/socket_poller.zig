const std = @import("std");
const builtin = @import("builtin");
const rt = @import("runtime.zig");
const linux = std.os.linux;
const windows = std.os.windows;
const is_linux = builtin.os.tag == .linux;
const Handle = std.Io.net.Socket.Handle;

pub const Event = struct { key: u64, readable: bool, writable: bool, failed: bool };
const Entry = struct { key: u64, stream: rt.Stream, readable: bool, writable: bool };
const AfdHandle = extern struct { handle: windows.HANDLE, events: u32, status: windows.NTSTATUS };
const AfdHeader = extern struct { timeout: i64, count: u32, exclusive: u32 };

/// One reactor owns registrations and readiness results. wake() is thread-safe.
pub const Poller = struct {
    epoll_fd: i32 = -1,
    wake_read: rt.Stream,
    wake_write: rt.Stream,
    entries: rt.List(Entry),
    positions: std.AutoHashMap(u64, usize),
    keys: std.AutoHashMap(Handle, u64),
    events: rt.List(Event),
    afd: rt.List(u64),

    pub fn init() !Poller {
        if (!is_linux and builtin.os.tag != .windows) return error.UnsupportedPollerPlatform;
        const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
        var listener = try address.listen(rt.io, .{ .reuse_address = true });
        defer listener.deinit(rt.io);
        const writer = try rt.connect("127.0.0.1", listener.socket.address.getPort(), 1000);
        errdefer rt.close(writer);
        const reader = try listener.accept(rt.io);
        errdefer rt.close(reader);
        try nonblocking(writer);
        try nonblocking(reader);
        var p: Poller = .{
            .wake_read = reader,
            .wake_write = writer,
            .entries = rt.List(Entry).init(rt.alloc),
            .positions = std.AutoHashMap(u64, usize).init(rt.alloc),
            .keys = std.AutoHashMap(Handle, u64).init(rt.alloc),
            .events = rt.List(Event).init(rt.alloc),
            .afd = rt.List(u64).init(rt.alloc),
        };
        errdefer {
            if (is_linux and p.epoll_fd >= 0) _ = linux.close(p.epoll_fd);
            p.entries.deinit();
            p.positions.deinit();
            p.keys.deinit();
            p.events.deinit();
            p.afd.deinit();
        }
        if (is_linux) {
            const fd = linux.epoll_create1(linux.EPOLL.CLOEXEC);
            if (linux.errno(fd) != .SUCCESS) return error.PollerCreateFailed;
            p.epoll_fd = @intCast(fd);
        }
        try p.watch(0, reader, true, false);
        return p;
    }
    pub fn deinit(p: *Poller) void {
        if (is_linux) _ = linux.close(p.epoll_fd);
        rt.close(p.wake_read);
        rt.close(p.wake_write);
        p.entries.deinit();
        p.positions.deinit();
        p.keys.deinit();
        p.events.deinit();
        p.afd.deinit();
    }
    pub fn wake(p: *Poller) void {
        _ = write(p.wake_write, "w") catch {};
    }
    pub fn drainWake(p: *Poller) void {
        var buffer: [1024]u8 = undefined;
        while (true) {
            const n = read(p.wake_read, &buffer) catch return;
            if (n == 0) return;
        }
    }
    pub fn watch(p: *Poller, key: u64, stream: rt.Stream, readable: bool, writable: bool) !void {
        const old = p.positions.get(key);
        if (old) |index| {
            if (p.entries.items[index].writable == writable and p.entries.items[index].readable == readable) return;
        } else {
            try p.entries.ensureUnusedCapacity(1);
            try p.positions.ensureUnusedCapacity(1);
            try p.keys.ensureUnusedCapacity(1);
        }
        if (is_linux) {
            var ev: linux.epoll_event = .{ .events = (if (readable) linux.EPOLL.IN else @as(u32, 0)) | linux.EPOLL.RDHUP | (if (writable) linux.EPOLL.OUT else @as(u32, 0)), .data = .{ .u64 = key } };
            const rc = linux.epoll_ctl(p.epoll_fd, if (old != null) linux.EPOLL.CTL_MOD else linux.EPOLL.CTL_ADD, stream.socket.handle, &ev);
            if (linux.errno(rc) != .SUCCESS) return error.PollerWatchFailed;
        }
        if (old) |index| {
            p.entries.items[index].writable = writable;
            p.entries.items[index].readable = readable;
        } else {
            p.positions.putAssumeCapacity(key, p.entries.items.len);
            p.keys.putAssumeCapacity(stream.socket.handle, key);
            p.entries.appendAssumeCapacity(.{ .key = key, .stream = stream, .readable = readable, .writable = writable });
        }
    }
    pub fn remove(p: *Poller, key: u64) void {
        const index = p.positions.get(key) orelse return;
        const entry = p.entries.swapRemove(index);
        if (is_linux) _ = linux.epoll_ctl(p.epoll_fd, linux.EPOLL.CTL_DEL, entry.stream.socket.handle, null);
        _ = p.positions.remove(key);
        _ = p.keys.remove(entry.stream.socket.handle);
        if (index < p.entries.items.len) p.positions.getPtr(p.entries.items[index].key).?.* = index;
    }
    pub fn wait(p: *Poller, ms: u32) ![]const Event {
        p.events.clearRetainingCapacity();
        if (is_linux) {
            var native: [256]linux.epoll_event = undefined;
            const n = linux.epoll_wait(p.epoll_fd, &native, native.len, @intCast(ms));
            switch (linux.errno(n)) {
                .SUCCESS => {},
                .INTR => return p.events.items,
                else => return error.PollerWaitFailed,
            }
            for (native[0..n]) |event| try p.events.append(.{ .key = event.data.u64, .readable = event.events & linux.EPOLL.IN != 0, .writable = event.events & linux.EPOLL.OUT != 0, .failed = event.events & (linux.EPOLL.ERR | linux.EPOLL.HUP | linux.EPOLL.RDHUP) != 0 });
        } else {
            const size = @sizeOf(AfdHeader) + @sizeOf(AfdHandle) * p.entries.items.len;
            try p.afd.resize((size + 7) / 8);
            const bytes = std.mem.sliceAsBytes(p.afd.items)[0..size];
            const header: *AfdHeader = @ptrCast(@alignCast(bytes.ptr));
            header.* = .{ .timeout = -@as(i64, @max(ms, 1)) * 10000, .count = @intCast(p.entries.items.len), .exclusive = 0 };
            const handles: [*]AfdHandle = @ptrCast(@alignCast(bytes.ptr + @sizeOf(AfdHeader)));
            for (p.entries.items, 0..) |entry, i| handles[i] = .{ .handle = entry.stream.socket.handle, .events = 0x38 | (if (entry.readable) @as(u32, 1) else 0) | (if (entry.writable) @as(u32, 4) else 0), .status = .SUCCESS };
            const result = (try rt.io.operate(.{ .device_io_control = .{ .file = .{ .handle = p.wake_read.socket.handle, .flags = .{ .nonblocking = true } }, .code = windows.IOCTL.AFD.POLL, .in = bytes, .out = bytes } })).device_io_control;
            if (result.u.Status == .TIMEOUT or result.u.Status == .IO_TIMEOUT) return p.events.items;
            if (result.u.Status != .SUCCESS) return error.PollerWaitFailed;
            if (header.count > p.entries.items.len) return error.InvalidPollResult;
            for (handles[0..header.count]) |handle| {
                if (handle.events == 0) continue;
                const key = p.keys.get(handle.handle) orelse continue;
                try p.events.append(.{ .key = key, .readable = handle.events & 1 != 0, .writable = handle.events & 4 != 0, .failed = handle.status != .SUCCESS or handle.events & 0x38 != 0 });
            }
        }
        return p.events.items;
    }
};

pub fn nonblocking(stream: rt.Stream) !void {
    if (!is_linux) {
        const info: windows.AFD.INFORMATION = .{ .InformationType = .NONBLOCKING_MODE, .Information = .{ .Boolean = .TRUE } };
        const result = (try rt.io.operate(.{ .device_io_control = .{ .file = .{ .handle = stream.socket.handle, .flags = .{ .nonblocking = false } }, .code = windows.IOCTL.AFD.SET_INFORMATION, .in = std.mem.asBytes(&info) } })).device_io_control;
        if (result.u.Status != .SUCCESS) return error.NonblockingModeFailed;
    }
}

// AFD_IMMEDIATE (0x4, Reserved0 bit 0) forbids pending receive/send IRPs.
pub fn read(stream: rt.Stream, buffer: []u8) !usize {
    if (is_linux) {
        while (true) {
            const n = linux.recvfrom(stream.socket.handle, buffer.ptr, buffer.len, linux.MSG.DONTWAIT, null, null);
            switch (linux.errno(n)) {
                .SUCCESS => return n,
                .INTR => continue,
                .AGAIN => return error.WouldBlock,
                else => return error.SocketReadFailed,
            }
        }
    } else {
        const buffers = [_]windows.AFD.WSABUF(.@"var"){.{ .buf = buffer.ptr, .len = @intCast(buffer.len) }};
        const info: windows.AFD.RECV_INFO = .{ .BufferArray = &buffers, .BufferCount = 1, .AfdFlags = .{ .NO_FAST_IO = true, .Reserved0 = 1 }, .TdiFlags = .{ .NORMAL = true } };
        const result = (try rt.io.operate(.{ .device_io_control = .{ .file = .{ .handle = stream.socket.handle, .flags = .{ .nonblocking = false } }, .code = windows.IOCTL.AFD.RECEIVE, .in = std.mem.asBytes(&info) } })).device_io_control;
        return switch (result.u.Status) {
            .SUCCESS => result.Information,
            .DEVICE_NOT_READY, .CANT_WAIT => error.WouldBlock,
            else => error.SocketReadFailed,
        };
    }
}

pub fn write(stream: rt.Stream, buffer: []const u8) !usize {
    if (is_linux) {
        while (true) {
            const n = linux.sendto(stream.socket.handle, buffer.ptr, buffer.len, linux.MSG.DONTWAIT | linux.MSG.NOSIGNAL, null, 0);
            switch (linux.errno(n)) {
                .SUCCESS => return n,
                .INTR => continue,
                .AGAIN => return error.WouldBlock,
                else => return error.SocketWriteFailed,
            }
        }
    } else {
        const buffers = [_]windows.AFD.WSABUF(.@"const"){.{ .buf = buffer.ptr, .len = @intCast(buffer.len) }};
        const info: windows.AFD.SEND_INFO = .{ .BufferArray = &buffers, .BufferCount = 1, .AfdFlags = .{ .NO_FAST_IO = true, .Reserved0 = 1 }, .TdiFlags = .{} };
        const result = (try rt.io.operate(.{ .device_io_control = .{ .file = .{ .handle = stream.socket.handle, .flags = .{ .nonblocking = false } }, .code = windows.IOCTL.AFD.SEND, .in = std.mem.asBytes(&info) } })).device_io_control;
        return switch (result.u.Status) {
            .SUCCESS => result.Information,
            .DEVICE_NOT_READY, .CANT_WAIT => error.WouldBlock,
            else => error.SocketWriteFailed,
        };
    }
}

test "poller wakeups are coalesced and drained without blocking" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var p = try Poller.init();
    defer p.deinit();
    p.wake();
    p.wake();
    const ready = try p.wait(200);
    try std.testing.expect(ready.len > 0);
    try std.testing.expectEqual(@as(u64, 0), ready[0].key);
    p.drainWake();
    var buffer: [16]u8 = undefined;
    try std.testing.expectError(error.WouldBlock, read(p.wake_read, &buffer));
    try std.testing.expectEqual(@as(usize, 0), (try p.wait(2)).len);
}

test "nonblocking sockets report backpressure and poller interests can be changed" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    var p = try Poller.init();
    defer p.deinit();
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(rt.io, .{ .reuse_address = true });
    defer listener.deinit(rt.io);
    const sender = try rt.connect("127.0.0.1", listener.socket.address.getPort(), 1000);
    defer rt.close(sender);
    const receiver = try listener.accept(rt.io);
    defer rt.close(receiver);
    try nonblocking(sender);
    try nonblocking(receiver);
    try p.watch(7, receiver, true, false);
    var buffer: [65536]u8 = @splat(42);
    try std.testing.expectError(error.WouldBlock, read(receiver, &buffer));
    try std.testing.expectEqual(@as(usize, 5), try write(sender, "hello"));
    const ready = try p.wait(200);
    try std.testing.expectEqual(@as(usize, 1), ready.len);
    try std.testing.expect(ready[0].key == 7 and ready[0].readable);
    try std.testing.expectEqual(@as(usize, 5), try read(receiver, &buffer));
    try std.testing.expectEqualStrings("hello", buffer[0..5]);
    try p.watch(7, receiver, false, false);
    _ = try write(sender, "paused");
    try std.testing.expectEqual(@as(usize, 0), (try p.wait(2)).len);
    try p.watch(7, receiver, true, false);
    try std.testing.expect((try p.wait(200))[0].readable);
    try std.testing.expectEqual(@as(usize, 6), try read(receiver, &buffer));
    try p.watch(7, receiver, true, true);
    const writable = try p.wait(200);
    try std.testing.expect(writable.len > 0 and writable[0].writable);
    p.remove(7);
    try std.testing.expectEqual(@as(usize, 0), (try p.wait(2)).len);
    var blocked = false;
    for (0..1024) |_| {
        _ = write(sender, &buffer) catch |err| {
            try std.testing.expectEqual(error.WouldBlock, err);
            blocked = true;
            break;
        };
    }
    try std.testing.expect(blocked);
}
