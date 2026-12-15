const std = @import("std");
pub const allowed: u32 = 0x1fffe000;
pub const Negotiated = struct { enabled: bool, mask: u32 };
pub fn negotiate(requested: u32, min_bits: u6, extension: bool) Negotiated {
    const mask = requested & allowed;
    const enabled = extension and @popCount(mask) >= min_bits;
    return .{ .enabled = enabled, .mask = if (enabled) mask else 0 };
}
pub fn effective(negotiated: u32, required: u32) u32 {
    return negotiated & ~required;
}
pub fn assemble(base: u32, mask: u32, bits: u32) u32 {
    return (base & ~mask) | bits;
}

test "all 65536 BIP310 subsets and 33 minimum-bit counts preserve required and nonrolling bits" {
    for (0..65536) |word| {
        const dense: u32 = @intCast(word);
        const requested = (dense << 13) | ~allowed;
        var count: u6 = 0;
        for (0..16) |bit| if (dense & (@as(u32, 1) << @as(u5, @intCast(bit))) != 0) {
            count += 1;
        };
        for (0..33) |minimum| {
            const result = negotiate(requested, @intCast(minimum), true);
            try std.testing.expectEqual(minimum <= count, result.enabled);
            try std.testing.expectEqual(if (minimum <= count) dense << 13 else 0, result.mask);
        }
        try std.testing.expect(!negotiate(requested, 0, false).enabled);
        // Per-bit basis plus a permutation of every required subset. The
        // mixed permutation enumerates every 16-bit required pattern once.
        for (0..18) |index| {
            const required = if (index < 16) @as(u32, 1) << @as(u5, @intCast(index + 13)) else if (index == 16) allowed else ((dense *% 40503 +% 17) & 65535) << 13;
            const mask = effective(dense << 13, required);
            try std.testing.expect(mask & required == 0);
            const base = 0xa0001fff | required;
            for ([_]u32{ 0, mask, mask & 0x15554000, mask & 0x0aaaa000 }) |bits| {
                const version = assemble(base, mask, bits);
                try std.testing.expectEqual(base & ~mask, version & ~mask);
                try std.testing.expectEqual(required, version & required);
                try std.testing.expectEqual(bits, version & mask);
            }
        }
    }
}
