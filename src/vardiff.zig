const std = @import("std");
const Config = @import("config.zig").Difficulty;
pub const State = struct {
    started_ms: i64 = 0,
    count: u32 = 0,
    work: f64 = 0,
    smoothed: f64 = 1,
    pub fn share(s: *State, assigned_difficulty: f64) void {
        s.count += 1;
        s.work += assigned_difficulty;
    }
    pub fn reset(s: *State, now: i64) void {
        s.started_ms = now;
        s.count = 0;
        s.work = 0;
    }
    pub fn evaluate(s: *State, config: Config, current: f64, now: i64) ?f64 {
        const elapsed = @max(0.05, @as(f64, @floatFromInt(now - s.started_ms)) / 1000);
        const full = elapsed >= config.retarget_time_secs;
        const burst = !full and s.count >= config.retarget_share_burst;
        if (!full and !burst) return null;
        var next = current * config.max_step_down;
        if (s.count > 0 and s.work > 0) {
            const ratio = s.work * config.target_time_secs / elapsed / current;
            const variance = config.variance_percent / 100;
            const low = 1 / (1 + variance);
            const high = 1 / (1 - variance);
            if (burst) {
                if (ratio <= high) return null;
                next = current * @min(ratio, config.max_step_up_burst);
            } else {
                s.smoothed += config.retarget_smoothing * (ratio - s.smoothed);
                if (s.smoothed >= low and s.smoothed <= high) {
                    s.reset(now);
                    return null;
                }
                next = current * std.math.clamp(s.smoothed, config.max_step_down, config.max_step_up);
            }
        }
        s.reset(now);
        s.smoothed = 1;
        next = std.math.clamp(next, config.min, config.max);
        return if (@abs(next - current) / current < 1e-9) null else next;
    }
};
test "zero share recovery, bounded bursts and old work weighting" {
    const c: Config = .{ .min = 1, .max = 1e9, .default = 100 };
    var s: State = .{};
    try std.testing.expectEqual(@as(?f64, 50), s.evaluate(c, 100, 30000));
    for (0..8) |_| s.share(100);
    try std.testing.expectEqual(@as(?f64, 3200), s.evaluate(c, 100, 30100));
    s.reset(0);
    for (0..8) |_| s.share(1);
    try std.testing.expectEqual(@as(?f64, null), s.evaluate(c, 100, 1000));
}
