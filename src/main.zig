const std = @import("std");
const rt = @import("runtime.zig");
const Config = @import("config.zig").Config;
const Rpc = @import("rpc.zig").Rpc;
const Engine = @import("engine.zig").Engine;
const Metrics = @import("metrics.zig").Metrics;
const Submitter = @import("submit.zig").Submitter;
const Stratum = @import("stratum.zig").Server;
const PeerManager = @import("peers.zig").Manager;
const Api = @import("api.zig").Server;
const Zmq = @import("zmq.zig").Subscriber;

pub fn main(init: std.process.Init) !u8 {
    rt.io = init.io;
    rt.alloc = init.gpa;
    try @import("shutdown.zig").install();
    defer @import("shutdown.zig").finish();
    return run(init) catch |err| {
        rt.errorLog("startup failed", .{ .reason = @errorName(err) });
        return err;
    };
}
fn run(init: std.process.Init) !u8 {
    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, rt.alloc);
    defer args.deinit();
    _ = args.next();
    var path: []const u8 = "config.json";
    var run_seconds: u32 = 0;
    var check = false;
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--config")) {
            path = try init.arena.allocator().dupe(u8, args.next() orelse return error.ConfigPathRequired);
        } else if (std.mem.eql(u8, arg, "--run-for")) {
            run_seconds = try std.fmt.parseInt(u32, args.next() orelse return error.DurationRequired, 10);
        } else if (std.mem.eql(u8, arg, "--check-config")) {
            check = true;
        } else if (std.mem.eql(u8, arg, "--version")) {
            try std.Io.File.stdout().writeStreamingAll(rt.io, "zig-solopool 0.1.0 / Zig " ++ @import("builtin").zig_version_string ++ "\n");
            return 0;
        } else return error.UnknownArgument;
    }
    rt.log("loading config", .{ .path = path });
    const bytes = try rt.readFile(rt.alloc, path, 1024 * 1024);
    defer rt.alloc.free(bytes);
    var parsed = try std.json.parseFromSlice(Config, rt.alloc, bytes, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    const c = &parsed.value;
    try c.validate();
    rt.setLogLevel(c.log_level);
    if (check) {
        rt.log("config valid", .{ .network = c.network, .coinbase = c.coinbase.address });
        return 0;
    }
    const stratum_addr = try std.Io.net.IpAddress.parse(c.stratum.listen_addr, c.stratum.listen_port);
    var api_buffer: [128]u8 = undefined;
    const api_addr = if (c.api.enabled) try std.fmt.bufPrint(&api_buffer, "{f}", .{try std.Io.net.IpAddress.parse(c.api.listen_addr, c.api.listen_port)}) else "disabled";
    var rpc_uri = try std.Uri.parse(c.bitcoind.rpc_url);
    rpc_uri.user = null;
    rpc_uri.password = null;
    rpc_uri.query = null;
    rpc_uri.fragment = null;
    rt.log("booting zig-solopool", .{
        .network = c.network,
        .stratum = stratum_addr,
        .api = api_addr,
        .coinbase = c.coinbase.address,
        .rpc = rt.fmt("{f}", .{rpc_uri}),
        .data_dir = c.runtime.data_dir,
    });
    try rt.mkdir(c.runtime.data_dir);
    const stats_path = try std.fs.path.join(rt.alloc, &.{ c.runtime.data_dir, "stats.json" });
    defer rt.alloc.free(stats_path);
    var stats = Metrics.init();
    defer stats.deinit();
    try stats.load(stats_path);
    var reactor_failed = false;
    {
        var rpc = Rpc.init(c);
        defer rpc.deinit();
        var engine = Engine.init(c, &rpc);
        engine.stats = &stats;
        defer engine.deinit();
        var submitter = try Submitter.init(c, &rpc, &engine, &stats, stats_path);
        defer submitter.deinit();
        engine.tip_context = &submitter;
        engine.tip_changed = Submitter.tipChanged;
        var stratum = Stratum.init(c, &engine, &stats, &submitter);
        defer stratum.deinit();
        // One shutdown barrier protects every reference held by background threads.
        defer rt.stopping.store(true, .release);
        try engine.start();
        defer {
            rt.stopping.store(true, .release);
            engine.join();
        }
        try submitter.start();
        defer {
            rt.stopping.store(true, .release);
            submitter.join();
        }
        try stratum.start();
        defer {
            stratum.stop();
            reactor_failed = stratum.reactor_failed;
        }
        var peers = try PeerManager.init(c, &engine);
        defer peers.deinit();
        try peers.start();
        defer peers.stop();
        var api = try Api.init(c, &engine, &stats, &stratum, &submitter, &peers);
        defer api.deinit();
        try api.start();
        defer api.stop();
        var zmq = Zmq.init();
        defer zmq.deinit();
        try zmq.start(c, &engine);
        defer zmq.stop();
        rt.debugLog("pool ready", .{ .zig = @import("builtin").zig_version_string });
        const deadline = if (run_seconds > 0) rt.mono() + @as(i64, run_seconds) * 1000 else std.math.maxInt(i64);
        var last_save = rt.mono();
        while (!rt.stopping.load(.acquire) and rt.mono() < deadline) {
            if (rt.mono() - last_save >= @as(i64, c.runtime.stats_interval_secs) * 1000) {
                stats.sample();
                stats.save(stats_path) catch |err| rt.warn("stats save failed", .{ .reason = @errorName(err) });
                last_save = rt.mono();
            }
            rt.sleep(50);
        }
        rt.stopping.store(true, .release);
        rt.log("pool stopping", .{});
    }
    // Persist after every producer has joined, including an in-flight submit.
    try stats.save(stats_path);
    return if (reactor_failed) 1 else 0;
}
