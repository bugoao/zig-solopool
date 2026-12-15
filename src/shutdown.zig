const std = @import("std");
const builtin = @import("builtin");
const rt = @import("runtime.zig");
var finished: std.atomic.Value(bool) = .init(false);
const Handler = *const fn (u32) callconv(.winapi) c_int;
extern "kernel32" fn SetConsoleCtrlHandler(?Handler, c_int) callconv(.winapi) c_int;
extern "kernel32" fn Sleep(u32) callconv(.winapi) void;

fn windowsControl(event: u32) callconv(.winapi) c_int {
    switch (event) {
        0, 1, 2, 5, 6 => {},
        else => return 0,
    }
    rt.stopping.store(true, .release);
    // Console close/logoff callbacks are followed by process termination when
    // the handler returns. Let the normal owner join and persist first.
    if (event >= 2) {
        var elapsed: u32 = 0;
        while (!finished.load(.acquire) and elapsed < 4500) : (elapsed += 10) Sleep(10);
    }
    return 1;
}
const PosixSignal = if (builtin.os.tag == .windows) u32 else std.posix.SIG;
fn posixControl(_: PosixSignal) callconv(.c) void {
    rt.stopping.store(true, .release);
}
pub fn install() !void {
    if (builtin.os.tag == .windows) {
        if (SetConsoleCtrlHandler(windowsControl, 1) == 0) return error.ConsoleControlRegistrationFailed;
    } else {
        const action: std.posix.Sigaction = .{ .handler = .{ .handler = posixControl }, .mask = std.posix.sigemptyset(), .flags = std.posix.SA.RESTART };
        std.posix.sigaction(.INT, &action, null);
        std.posix.sigaction(.TERM, &action, null);
        std.posix.sigaction(.HUP, &action, null);
    }
}
pub fn finish() void {
    finished.store(true, .release);
}
