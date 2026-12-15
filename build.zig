const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const root = b.createModule(.{ .root_source_file = b.path("src/main.zig"), .target = target, .optimize = optimize });
    const exe = b.addExecutable(.{ .name = "zig-solopool", .root_module = root });
    b.installArtifact(exe);
    const run = b.addRunArtifact(exe);
    b.step("run", "Run the pool").dependOn(&run.step);
    const unit = b.addTest(.{ .root_module = b.createModule(.{ .root_source_file = b.path("src/tests.zig"), .target = target, .optimize = optimize }) });
    b.step("test", "Run consensus, protocol and lifecycle tests").dependOn(&b.addRunArtifact(unit).step);
}
