const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Config = @import("config.zig").Config;
const Engine = @import("engine.zig").Engine;
const Job = @import("job.zig").Job;
const Metrics = @import("metrics.zig").Metrics;
const Label = @import("metrics.zig").Label;
const Submitter = @import("submit.zig").Submitter;
const Receipt = @import("submit.zig").Receipt;
const VarDiff = @import("vardiff.zig").State;
const rolling = @import("version_rolling.zig");
const net = @import("socket_poller.zig");

const Assignment = struct { id: u64, generation: u64, job: *Job, diff: f64, target: u256, mask: u32, expires: i64 = std.math.maxInt(i64) };
const JobFrame = struct { job: *Job, clean: bool };
const Frame = struct { bytes: []u8, authorize: bool = false };
const Seen = struct { prev: btc.Hash };
const BlockReply = struct {
    receipt: *Receipt,
    id: std.json.Value,
    hash: btc.Hash,
    diff: f64,
    elapsed: u64,

    fn deinit(reply: BlockReply) void {
        if (reply.id == .string) rt.alloc.free(reply.id.string);
        reply.receipt.release();
    }
};
const SentJob = struct { id: u64, publication: u64, clean: bool, mask_changed: bool, difficulty_changed: bool, diff: f64 };
const Output = struct { bytes: []u8, offset: usize = 0, deadline: i64, authorize: bool = false, job: ?SentJob = null };

pub const Server = struct {
    config: *const Config,
    engine: *Engine,
    stats: *Metrics,
    submit: *Submitter,
    mutex: rt.Mutex = .{},
    clients: std.AutoHashMap(u64, *Client),
    listener: ?std.Io.net.Server = null,
    thread: ?std.Thread = null,
    io_thread: ?std.Thread = null,
    poller: ?net.Poller = null,
    next_extranonce: u64 = 0,
    subscriptions: usize = 0,
    listening: std.atomic.Value(bool) = .init(false),
    // The reactor writes this and the owner reads it after joining the reactor.
    reactor_failed: bool = false,

    pub fn init(c: *const Config, e: *Engine, m: *Metrics, s: *Submitter) Server {
        return .{ .config = c, .engine = e, .stats = m, .submit = s, .clients = std.AutoHashMap(u64, *Client).init(rt.alloc) };
    }
    pub fn start(s: *Server) !void {
        const address = try std.Io.net.IpAddress.parse(s.config.stratum.listen_addr, s.config.stratum.listen_port);
        s.listener = try address.listen(rt.io, .{ .reuse_address = true });
        errdefer {
            s.listener.?.deinit(rt.io);
            s.listener = null;
        }
        s.poller = try net.Poller.init();
        errdefer {
            s.poller.?.deinit();
            s.poller = null;
        }
        s.engine.mutex.lock();
        s.engine.notify_context = s;
        s.engine.notify = broadcast;
        s.engine.mutex.unlock();
        s.listening.store(true, .release);
        s.io_thread = std.Thread.spawn(.{ .stack_size = 512 * 1024 }, eventLoop, .{s}) catch |err| {
            s.listening.store(false, .release);
            return err;
        };
        errdefer {
            s.listening.store(false, .release);
            s.poller.?.wake();
            s.io_thread.?.join();
            s.io_thread = null;
        }
        s.thread = try std.Thread.spawn(.{ .stack_size = 512 * 1024 }, acceptLoop, .{s});
        rt.log("Stratum V1 listening", .{
            .addr = s.listener.?.socket.address,
            .io_backend = if (@import("builtin").os.tag == .linux) "epoll" else "afd_poll",
            .io_threads = @as(u8, 2),
            .idle_timeout_secs = s.config.stratum.idle_timeout_secs,
            .max_message_bytes = s.config.stratum.max_message_bytes,
            .send_queue_capacity = s.config.stratum.send_queue_capacity,
            .write_timeout_secs = s.config.stratum.write_timeout_secs,
            .clean_broadcast_timeout_ms = s.config.stratum.clean_broadcast_timeout_ms,
            .late_share_grace_ms = s.config.stratum.late_share_grace_ms,
        });
    }
    pub fn stop(s: *Server) void {
        s.listening.store(false, .release);
        if (@import("builtin").os.tag != .windows) if (s.listener) |listener| {
            const stream: rt.Stream = .{ .socket = listener.socket };
            rt.shutdown(stream);
        };
        // Wake accept on platforms whose listening socket ignores shutdown.
        const host = if (std.mem.eql(u8, s.config.stratum.listen_addr, "0.0.0.0")) "127.0.0.1" else if (std.mem.eql(u8, s.config.stratum.listen_addr, "::")) "::1" else s.config.stratum.listen_addr;
        if (rt.connect(host, s.config.stratum.listen_port, 100)) |waker| rt.close(waker) else |_| {}
        if (s.thread) |t| {
            t.join();
            s.thread = null;
        }
        if (s.poller) |*poller| poller.wake();
        if (s.io_thread) |thread| {
            thread.join();
            s.io_thread = null;
        }
        if (s.listener) |*listener| {
            listener.deinit(rt.io);
            s.listener = null;
        }
    }
    pub fn deinit(s: *Server) void {
        if (s.poller) |*poller| poller.deinit();
        s.clients.deinit();
    }
    fn wakeReactor(context: *anyopaque) void {
        const s: *Server = @ptrCast(@alignCast(context));
        // The submission workers join before the server disposes the poller.
        s.poller.?.wake();
    }
    fn broadcast(context: *anyopaque, j: *Job, clean: bool) void {
        const s: *Server = @ptrCast(@alignCast(context));
        s.mutex.lock();
        defer s.mutex.unlock();
        if (!s.listening.load(.acquire)) return;
        var it = s.clients.valueIterator();
        while (it.next()) |c| c.*.queueJob(j, clean);
        s.poller.?.wake();
    }
    fn acceptLoop(s: *Server) void {
        while (s.listening.load(.acquire) and !rt.stopping.load(.acquire)) {
            const stream = s.listener.?.accept(rt.io) catch {
                if (!s.listening.load(.acquire)) break;
                rt.sleep(50);
                continue;
            };
            if (!s.listening.load(.acquire) or rt.stopping.load(.acquire)) {
                rt.close(stream);
                break;
            }
            if (s.engine.rpcGraceExpired()) {
                rt.close(stream);
                continue;
            }
            s.acceptClient(stream) catch |err| {
                rt.close(stream);
                if (err != error.ConnectionLimitReached) rt.warn("Stratum connection failed", .{ .peer = stream.socket.address, .reason = @errorName(err) });
            };
        }
    }
    // Caller holds the server mutex. Only exhaustion of unique en1 values rejects a lease.
    fn nextExtranonceLocked(s: *Server) !u64 {
        const size = s.config.stratum.extranonce1_size;
        const mask: u64 = if (size == 8) std.math.maxInt(u64) else (@as(u64, 1) << @as(u6, @intCast(size * 8))) - 1;
        var nonce: u64 = 0;
        var available = false;
        for (0..s.clients.count() + 1) |_| {
            s.next_extranonce +%= 1;
            nonce = s.next_extranonce & mask;
            var it = s.clients.valueIterator();
            var collision = false;
            while (it.next()) |c| {
                if (c.*.nonce == nonce) {
                    collision = true;
                    break;
                }
            }
            if (!collision) {
                available = true;
                break;
            }
        }
        if (!available) return error.ExtranonceExhausted;
        return nonce;
    }
    fn acceptClient(s: *Server, stream: rt.Stream) !void {
        s.mutex.lock();
        defer s.mutex.unlock();
        if (!s.listening.load(.acquire)) return error.ServerStopping;
        if (s.engine.rpcGraceExpired()) return error.RpcUnavailable;
        try s.ensureClientCapacity();
        try rt.tcpNoDelay(stream);
        try net.nonblocking(stream);
        const nonce = try s.nextExtranonceLocked();
        var random: [8]u8 = undefined;
        var id: u64 = 0;
        while (id == 0 or s.clients.contains(id)) {
            rt.io.random(&random);
            id = std.mem.readInt(u64, &random, .little) & 0x1fffffffffffff;
        }
        const c = try rt.alloc.create(Client);
        errdefer rt.alloc.destroy(c);
        c.* = try Client.init(s, stream, id, nonce);
        errdefer c.deinit();
        try s.clients.put(id, c);
        errdefer _ = s.clients.remove(id);
        s.poller.?.wake();
        rt.log("miner connected", .{ .peer = stream.socket.address, .connections = s.clients.count() });
    }
    fn ensureClientCapacity(s: *Server) !void {
        if (s.clients.count() >= s.config.stratum.connection_limit) return error.ConnectionLimitReached;
    }
    fn closeClient(s: *Server, c: *Client) void {
        // Removing under the registry lock waits for any in-flight broadcast.
        s.mutex.lock();
        _ = s.clients.remove(c.id);
        if (c.subscribed) s.subscriptions -= 1;
        const connections = s.clients.count();
        s.mutex.unlock();
        s.poller.?.remove(c.id);
        c.closed.store(true, .release);
        const summary = s.stats.disconnect(c.id);
        rt.close(c.stream);
        rt.log("miner disconnected", .{ .peer = c.stream.socket.address, .en1 = c.ex1_hex.text(), .ua = c.agent.text(), .authorized = c.authorized, .reason = c.close_reason, .queue_len = c.queue_len, .last_job = c.last_sent, .template = c.last_template, .shares = summary.shares, .best_diff = rt.fmt("{e:.5}", .{summary.best_diff}), .connections = connections });
        c.deinit();
        rt.alloc.destroy(c);
    }
    fn eventLoop(s: *Server) void {
        const result = s.runEvents();
        s.listening.store(false, .release);
        result catch |err| {
            s.reactor_failed = true;
            rt.stopping.store(true, .release);
            rt.errorLog("Stratum reactor failed", .{ .reason = @errorName(err) });
        };
        while (true) {
            s.mutex.lock();
            var it = s.clients.valueIterator();
            const client = if (it.next()) |entry| entry.* else null;
            s.mutex.unlock();
            s.closeClient(client orelse break);
        }
    }
    fn runEvents(s: *Server) !void {
        var snapshot = rt.List(*Client).init(rt.alloc);
        defer snapshot.deinit();
        var last_maintenance: i64 = 0;
        while (s.listening.load(.acquire) and !rt.stopping.load(.acquire)) {
            snapshot.clearRetainingCapacity();
            {
                s.mutex.lock();
                defer s.mutex.unlock();
                try snapshot.ensureUnusedCapacity(s.clients.count());
                var it = s.clients.valueIterator();
                while (it.next()) |entry| snapshot.appendAssumeCapacity(entry.*);
            }
            const now = rt.mono();
            const maintain = now - last_maintenance >= 200;
            if (maintain) last_maintenance = now;
            var runnable = false;
            for (snapshot.items) |c| {
                if (maintain and !c.closed.load(.acquire)) {
                    if (s.engine.rpcGraceExpired()) c.stop("RpcUnavailable");
                    c.maintenance();
                    if (!c.authorized and s.config.stratum.idle_timeout_secs != 0 and now - c.started > @as(i64, s.config.stratum.idle_timeout_secs) * 1000) c.stop("AuthorizationTimeout");
                }
                if (!c.closed.load(.acquire)) c.flush() catch |err| c.fail(err);
                if (!c.closed.load(.acquire) and c.runnable) c.consumeInput() catch |err| c.fail(err);
                if (!c.closed.load(.acquire)) c.flush() catch |err| c.fail(err);
                if (c.closed.load(.acquire)) {
                    s.closeClient(c);
                    continue;
                }
                runnable = runnable or c.runnable;
                c.mutex.lock();
                const writable = c.output != null or c.queue_len > 0 or c.pending_job != null;
                c.mutex.unlock();
                try s.poller.?.watch(c.id, c.stream, c.canConsume(), writable);
            }
            const events = try s.poller.?.wait(if (runnable) 0 else 200);
            for (events) |event| {
                if (event.key == 0) {
                    s.poller.?.drainWake();
                    continue;
                }
                s.mutex.lock();
                const found = s.clients.get(event.key);
                s.mutex.unlock();
                const c = found orelse continue;
                if (c.closed.load(.acquire)) continue;
                if (event.readable and c.canConsume()) c.receive() catch |err| c.fail(err);
                if (!c.closed.load(.acquire) and (event.writable or event.readable)) c.flush() catch |err| c.fail(err);
                if (event.failed) c.stop("SocketEventFailed");
            }
        }
    }
};

const Client = struct {
    server: *Server,
    stream: rt.Stream,
    id: u64,
    nonce: u64,
    ex1: [8]u8 = @splat(0),
    ex1_hex: Label = .{},
    name: Label = .{},
    agent: Label = .{},
    mutex: rt.Mutex = .{},
    closed: std.atomic.Value(bool) = .init(false),
    queue: []Frame,
    queue_head: usize = 0,
    queue_len: usize = 0,
    pending_job: ?JobFrame = null,
    block_reply: ?BlockReply = null,
    auth_response_sent: bool = false,
    rotate_requested: bool = false,
    generation: u64 = 0,
    last_template: u64 = 0,
    close_reason: []const u8 = "ServerStopping",
    retired_assignments: [32]u64 = @splat(0),
    next_retired_assignment: usize = 0,
    assignments: rt.List(Assignment),
    seen: std.AutoHashMap(btc.Hash, Seen),
    seen_prune_keys: rt.List(btc.Hash),
    seen_prune_pending: bool = false,
    subscribed: bool = false,
    authorized: bool = false,
    diff: f64,
    // Retain the preferred difficulty across temporary network caps.
    preferred_diff: f64,
    pending_diff: ?f64 = null,
    rolling: bool = false,
    negotiated_mask: u32 = 0,
    advertised_mask: u32 = 0,
    vardiff: VarDiff = .{},
    last_sent: u64 = 0,
    started: i64,
    input: rt.List(u8),
    input_start: usize = 0,
    input_scan: usize = 0,
    output: ?Output = null,
    runnable: bool = false,

    fn init(server: *Server, stream: rt.Stream, id: u64, nonce: u64) !Client {
        var c: Client = .{ .server = server, .stream = stream, .id = id, .nonce = nonce, .queue = try rt.alloc.alloc(Frame, server.config.stratum.send_queue_capacity), .input = rt.List(u8).init(rt.alloc), .assignments = rt.List(Assignment).init(rt.alloc), .seen = std.AutoHashMap(btc.Hash, Seen).init(rt.alloc), .seen_prune_keys = rt.List(btc.Hash).init(rt.alloc), .diff = server.config.difficulty.default, .preferred_diff = server.config.difficulty.default, .started = rt.mono() };
        errdefer c.deinit();
        for (0..server.config.stratum.extranonce1_size) |i| c.ex1[i] = @truncate(nonce >> @as(u6, @intCast(i * 8)));
        const text = try btc.hex(rt.alloc, c.ex1[0..server.config.stratum.extranonce1_size]);
        defer rt.alloc.free(text);
        c.ex1_hex = Label.init(text);
        c.vardiff.reset(c.started);
        return c;
    }
    fn deinit(c: *Client) void {
        for (c.assignments.items) |a| a.job.release();
        c.assignments.deinit();
        c.seen.deinit();
        c.seen_prune_keys.deinit();
        c.input.deinit();
        if (c.output) |output| rt.alloc.free(output.bytes);
        if (c.pending_job) |frame| frame.job.release();
        if (c.block_reply) |reply_pending| reply_pending.deinit();
        for (0..c.queue_len) |i| releaseFrame(c.queue[(c.queue_head + i) % c.queue.len]);
        rt.alloc.free(c.queue);
    }
    fn releaseFrame(frame: Frame) void {
        rt.alloc.free(frame.bytes);
    }
    fn stop(c: *Client, reason: []const u8) void {
        if (c.closed.load(.acquire)) return;
        c.close_reason = reason;
        c.closed.store(true, .release);
    }
    fn stopSlow(c: *Client, reason: []const u8) void {
        if (!c.closed.load(.acquire)) {
            c.stop(reason);
            c.server.stats.slowDisconnect();
            rt.warn("slow miner disconnected", .{ .peer = c.stream.socket.address, .reason = reason });
        }
    }
    fn fail(c: *Client, err: anyerror) void {
        if (err == error.Timeout or err == error.JobWriteTimeout or err == error.CleanBroadcastTimeout) c.stopSlow(@errorName(err)) else {
            c.stop(@errorName(err));
            rt.debugLog("miner connection closed", .{ .peer = c.stream.socket.address, .reason = @errorName(err) });
        }
    }
    /// Owns the frame in all cases. Caller holds mutex.
    fn pushLocked(c: *Client, frame: Frame) void {
        if (c.closed.load(.acquire)) {
            releaseFrame(frame);
            return;
        }
        if (c.queue_len == c.queue.len) {
            releaseFrame(frame);
            c.stopSlow("SendQueueFull");
            return;
        }
        c.queue[(c.queue_head + c.queue_len) % c.queue.len] = frame;
        c.queue_len += 1;
    }
    fn queueJob(c: *Client, j: *Job, clean: bool) void {
        c.mutex.lock();
        defer c.mutex.unlock();
        if (!c.authorized or !c.subscribed or c.closed.load(.acquire) or j.publication < c.last_template) return;
        var must_clean = clean;
        if (c.pending_job) |old| {
            if (old.job.publication > j.publication) return;
            must_clean = must_clean or old.clean;
            old.job.release();
        }
        c.pending_job = .{ .job = j.retain(), .clean = must_clean };
    }
    fn encodeJsonLine(value: anytype) error{OutOfMemory}![]u8 {
        var output = std.Io.Writer.Allocating.init(rt.alloc);
        defer output.deinit();
        std.json.Stringify.value(value, .{}, &output.writer) catch return error.OutOfMemory;
        output.writer.writeByte('\n') catch return error.OutOfMemory;
        return output.toOwnedSlice();
    }
    fn send(c: *Client, value: anytype) !void {
        const line = try encodeJsonLine(value);
        c.mutex.lock();
        defer c.mutex.unlock();
        c.pushLocked(.{ .bytes = line });
    }
    fn reply(c: *Client, id: std.json.Value, result: anytype) !void {
        try c.send(.{ .id = id, .result = result, .@"error" = @as(?bool, null) });
    }
    fn reject(c: *Client, id: std.json.Value, code: u8, message: []const u8) !void {
        c.server.stats.reject(c.id, code);
        try c.send(.{ .id = id, .result = false, .@"error" = .{ code, message, @as(?bool, null) } });
    }
    fn receive(c: *Client) !void {
        const limit = @as(usize, c.server.config.stratum.max_message_bytes) + 1;
        // Limit work per readiness notification so a flooding miner cannot starve peers.
        for (0..4) |_| {
            if (!c.canConsume()) return;
            const unread = c.input.items.len - c.input_start;
            if (unread >= limit) return error.MessageTooLarge;
            const read_size = @min(@as(usize, 4096), limit - unread);
            if (c.input.capacity - c.input.items.len < read_size) {
                if (c.input_start > 0) {
                    std.mem.copyForwards(u8, c.input.items[0..unread], c.input.items[c.input_start..]);
                    c.input_scan -= c.input_start;
                    c.input_start = 0;
                    c.input.items.len = unread;
                }
                try c.input.ensureUnusedCapacity(read_size);
            }
            const tail = c.input.allocatedSlice()[c.input.items.len..][0..read_size];
            const n = net.read(c.stream, tail) catch |err| {
                if (err == error.WouldBlock) return;
                return err;
            };
            if (n == 0) return error.EndOfStream;
            c.input.items.len += n;
            try c.consumeInput();
            if (c.runnable or c.closed.load(.acquire)) return;
        }
    }
    fn canConsume(c: *Client) bool {
        c.mutex.lock();
        defer c.mutex.unlock();
        if (c.block_reply != null or c.queue_len == c.queue.len) return false;
        if (c.rotate_requested) {
            if (c.server.engine.acquire()) |job| {
                job.release();
                return false;
            }
        }
        return true;
    }
    // input_scan caches an unconsumed newline, or the end of the scanned input.
    fn nextNewline(c: *Client) ?usize {
        if (std.mem.indexOfScalar(u8, c.input.items[c.input_scan..], '\n')) |offset| {
            c.input_scan += offset;
            return c.input_scan;
        }
        c.input_scan = c.input.items.len;
        return null;
    }
    fn refreshRunnable(c: *Client) void {
        const has_line = c.nextNewline() != null;
        c.runnable = c.canConsume() and has_line;
    }
    fn consumeInput(c: *Client) !void {
        var count: usize = 0;
        while (c.nextNewline()) |index| {
            if (!c.canConsume()) break;
            if (index - c.input_start > c.server.config.stratum.max_message_bytes) return error.MessageTooLarge;
            const line = std.mem.trim(u8, c.input.items[c.input_start..index], "\r ");
            if (line.len > 0) try c.request(line);
            c.input_start = index + 1;
            c.input_scan = c.input_start;
            count += 1;
            if (count == 32 or c.closed.load(.acquire)) break;
        }
        if (c.input_start == c.input.items.len) {
            c.input.clearRetainingCapacity();
            c.input_start = 0;
            c.input_scan = 0;
        }
        c.refreshRunnable();
        if (c.input_scan == c.input.items.len and c.input.items.len - c.input_start >= c.server.config.stratum.max_message_bytes) return error.MessageTooLarge;
    }
    fn maintenance(c: *Client) void {
        c.mutex.lock();
        defer c.mutex.unlock();
        c.pruneLocked();
        if (!c.authorized or c.pending_diff != null) return;
        const limits = c.server.config.difficulty;
        // No configured step can lower a network cap below the minimum.
        // Discard that sampling window without overwriting the miner's preference.
        if (c.diff < limits.min) return c.vardiff.reset(rt.mono());
        c.pending_diff = c.vardiff.evaluate(limits, c.diff, rt.mono());
    }
    fn pruneLocked(c: *Client) void {
        const had_assignments = c.assignments.items.len > 0;
        var i: usize = 0;
        while (i < c.assignments.items.len) {
            const a = c.assignments.items[i];
            if (a.expires <= rt.mono() or c.server.engine.workStatus(a.job.id) == .expired) {
                const old = c.assignments.orderedRemove(i);
                c.rememberRetiredAssignment(old.id);
                const prev = old.job.prev;
                var retained = false;
                for (c.assignments.items) |remaining| {
                    if (std.mem.eql(u8, &remaining.job.prev, &prev)) {
                        retained = true;
                        break;
                    }
                }
                if (!retained) c.seen_prune_pending = true;
                old.job.release();
            } else i += 1;
        }
        // Resuming after all assignments expired must not reuse cleared hash history.
        if (had_assignments and c.assignments.items.len == 0) c.rotate_requested = true;
        if (!c.seen_prune_pending) return;
        c.seen_prune_keys.clearRetainingCapacity();
        var it = c.seen.iterator();
        while (it.next()) |entry| {
            var alive = false;
            for (c.assignments.items) |a| {
                if (std.mem.eql(u8, &a.job.prev, &entry.value_ptr.prev)) {
                    alive = true;
                    break;
                }
            }
            if (!alive) c.seen_prune_keys.append(entry.key_ptr.*) catch return;
        }
        for (c.seen_prune_keys.items) |key| _ = c.seen.remove(key);
        c.seen_prune_keys.clearRetainingCapacity();
        c.seen_prune_pending = false;
    }
    fn flush(c: *Client) !void {
        if (c.block_reply) |pending| {
            const status = pending.receipt.status.load(.acquire);
            if (status != .pending) {
                c.block_reply = null;
                defer pending.deinit();
                if (status == .ready) {
                    try c.acceptShare(pending.id, pending.hash, pending.diff, true, pending.elapsed);
                } else {
                    _ = c.seen.remove(pending.hash);
                    rt.warn("share rejected", .{
                        .reason = "block_storage_unavailable",
                        .code = 20,
                        .peer = c.stream.socket.address,
                        .en1 = c.ex1_hex.text(),
                        .ua = c.agent.text(),
                        .subscribed = c.subscribed,
                        .authorized = c.authorized,
                        .assigned_diff = pending.diff,
                        .share_hash = rt.fmt("{x:0>64}", .{std.mem.readInt(u256, &pending.hash, .little)}),
                        .actual_diff = btc.difficulty(pending.hash),
                    });
                    try c.reject(pending.id, 20, "Block storage unavailable");
                }
            }
        }
        defer c.refreshRunnable();
        // Local difficulty and history changes never publish a global template.
        if (c.authorized and (c.pending_diff != null or c.rotate_requested)) {
            if (c.server.engine.acquire()) |j| {
                defer j.release();
                c.queueJob(j, false);
            }
        }
        var bytes_sent: usize = 0;
        var frames: usize = 0;
        while (bytes_sent < 65536 and frames < 32 and !c.closed.load(.acquire)) {
            if (c.output == null) {
                c.mutex.lock();
                const urgent_job = if (c.pending_job) |j| j.clean or (j.job.template_clean and j.job.publication > c.last_template) or c.rotate_requested else false;
                if (c.auth_response_sent and c.pending_job != null and (c.queue_len == 0 or urgent_job)) {
                    const frame = c.pending_job.?;
                    c.pending_job = null;
                    c.mutex.unlock();
                    defer frame.job.release();
                    c.output = try c.prepareJob(frame);
                } else if (c.queue_len > 0) {
                    const frame = c.queue[c.queue_head];
                    c.queue_head = (c.queue_head + 1) % c.queue.len;
                    c.queue_len -= 1;
                    c.mutex.unlock();
                    c.output = .{ .bytes = frame.bytes, .authorize = frame.authorize, .deadline = rt.mono() + @as(i64, c.server.config.stratum.write_timeout_secs) * 1000 };
                } else {
                    c.mutex.unlock();
                    return;
                }
                frames += 1;
                if (c.output == null) continue;
            }
            const output = &c.output.?;
            if (rt.mono() >= output.deadline) return if (output.job) |j| (if (j.clean) error.CleanBroadcastTimeout else error.JobWriteTimeout) else error.Timeout;
            const remaining = output.bytes[output.offset..];
            const n = net.write(c.stream, remaining[0..@min(remaining.len, 65536 - bytes_sent)]) catch |err| {
                if (err == error.WouldBlock) return;
                return err;
            };
            if (n == 0) return error.EndOfStream;
            output.offset += n;
            bytes_sent += n;
            if (output.offset == output.bytes.len) {
                const sent = output.*;
                c.output = null;
                rt.alloc.free(sent.bytes);
                if (sent.authorize) c.auth_response_sent = true;
                if (sent.job) |job| c.finishJob(job);
            }
        }
    }
    fn prepareJob(c: *Client, frame: JobFrame) !?Output {
        const j = frame.job;
        if (!c.server.engine.live(j.id)) return null;
        c.mutex.lock();
        defer c.mutex.unlock();
        if (j.publication < c.last_template or !c.authorized) return null;
        c.pruneLocked();
        const preferred = c.pending_diff orelse c.preferred_diff;
        // Leave one ppm for miner rounding. Check the exact integer target
        // before sending anything, including when the configured minimum is higher.
        const network_diff = @as(f64, @floatFromInt(btc.diff_one)) / @as(f64, @floatFromInt(j.target));
        const diff = @min(preferred, network_diff * 0.999999);
        const target = try btc.shareTarget(diff);
        if (target < j.target) return error.InvalidDifficulty;
        const changed = diff != c.diff;
        if (j.publication == c.last_template and !changed and !c.rotate_requested) {
            c.preferred_diff = preferred;
            c.pending_diff = null;
            return null;
        }
        const max_assignments = @as(usize, c.server.config.runtime.keep_old_jobs) + c.server.config.runtime.max_retired_jobs + 2;
        const rotate = c.rotate_requested or c.assignments.items.len >= max_assignments;
        const generation = if (rotate) try std.math.add(u64, c.generation, 1) else c.generation;
        const mask = if (c.rolling) rolling.effective(c.negotiated_mask, j.required) else 0;
        const mask_changed = c.rolling and mask != c.advertised_mask;
        const id = if (j.publication > c.last_template and j.id > c.last_sent) j.id else c.server.engine.nextId();
        const sent: SentJob = .{ .id = id, .publication = j.publication, .clean = frame.clean or (j.publication > c.last_template and j.template_clean) or mask_changed or rotate or c.last_sent == 0, .mask_changed = mask_changed, .difficulty_changed = changed or c.last_sent == 0, .diff = diff };
        var output = rt.List(u8).init(rt.alloc);
        errdefer output.deinit();
        if (sent.difficulty_changed) try output.print("{{\"id\":null,\"method\":\"mining.set_difficulty\",\"params\":[{d}]}}\n", .{sent.diff});
        if (sent.mask_changed) try output.print("{{\"id\":null,\"method\":\"mining.set_version_mask\",\"params\":[\"{x:0>8}\"]}}\n", .{mask});
        try j.writeNotify(&output, id, generation, sent.clean);
        try c.assignments.ensureUnusedCapacity(1);
        const bytes = try output.toOwnedSlice();
        // Commit only after every allocation succeeds; old work cannot survive a cache reset.
        if (rotate) {
            for (c.assignments.items) |a| {
                c.rememberRetiredAssignment(a.id);
                a.job.release();
            }
            c.assignments.clearRetainingCapacity();
            c.seen.clearRetainingCapacity();
            c.seen_prune_keys.clearRetainingCapacity();
            c.seen_prune_pending = false;
        }
        c.assignments.appendAssumeCapacity(.{
            .id = id,
            .generation = generation,
            .job = j.retain(),
            .diff = diff,
            .target = target,
            .mask = mask,
            .expires = std.math.maxInt(i64),
        });
        c.generation = generation;
        c.rotate_requested = false;
        c.diff = diff;
        c.preferred_diff = preferred;
        c.pending_diff = null;
        c.advertised_mask = mask;
        if (changed) c.vardiff.reset(rt.mono());
        const timeout_ms = if (sent.clean) @min(@as(i64, c.server.config.stratum.write_timeout_secs) * 1000, c.server.config.stratum.clean_broadcast_timeout_ms) else @as(i64, c.server.config.stratum.write_timeout_secs) * 1000;
        return .{ .bytes = bytes, .deadline = rt.mono() + timeout_ms, .job = sent };
    }
    fn finishJob(c: *Client, sent: SentJob) void {
        c.mutex.lock();
        c.last_sent = sent.id;
        c.last_template = sent.publication;
        for (c.assignments.items) |*a| {
            if (a.id != sent.id) {
                if (sent.mask_changed) {
                    a.expires = 0;
                } else if (!a.job.fast) {
                    const grace = if (sent.clean)
                        c.server.config.stratum.late_share_grace_ms
                    else
                        @as(i64, c.server.config.runtime.retired_job_max_age_secs) * 1000;
                    a.expires = @min(a.expires, rt.mono() + grace);
                }
            }
        }
        c.mutex.unlock();
        c.server.stats.setDiff(c.id, sent.diff);
    }
    // Called with the client lock held. Keep only IDs once jobs are released.
    fn rememberRetiredAssignment(c: *Client, id: u64) void {
        c.retired_assignments[c.next_retired_assignment] = id;
        c.next_retired_assignment = (c.next_retired_assignment + 1) % c.retired_assignments.len;
    }
    fn submittedText(params: []const std.json.Value, index: usize) ?[]const u8 {
        if (index >= params.len or params[index] != .string) return null;
        return params[index].string;
    }
    fn diagnosticHex(text: ?[]const u8, max_len: usize) []const u8 {
        const value = text orelse return "invalid";
        if (value.len == 0 or value.len > max_len) return "invalid";
        for (value) |byte| switch (byte) {
            '0'...'9', 'a'...'f', 'A'...'F' => {},
            else => return "invalid",
        };
        return value;
    }
    fn rejectShare(c: *Client, id: std.json.Value, params: []const std.json.Value, code: u8, message: []const u8, reason: []const u8, assignment: ?Assignment, hash: ?btc.Hash) !void {
        if (rt.log_level != .err) {
            const token = diagnosticHex(submittedText(params, 1), 16);
            const extra = submittedText(params, 2);
            rt.warn("share rejected", .{
                .reason = reason,
                .code = code,
                .peer = c.stream.socket.address,
                .en1 = c.ex1_hex.text(),
                .ua = c.agent.text(),
                .subscribed = c.subscribed,
                .authorized = c.authorized,
                .job_token = token,
                .job_id = token,
                .template_job = if (assignment) |a| a.job.id_text else null,
                .height = if (assignment) |a| a.job.height else null,
                .en2 = diagnosticHex(extra, 16),
                .en2_hex_length = if (extra) |value| value.len else null,
                .ntime = diagnosticHex(submittedText(params, 3), 8),
                .nonce = diagnosticHex(submittedText(params, 4), 8),
                .version_bits = if (params.len < 6) "none" else diagnosticHex(submittedText(params, 5), 8),
                .effective_version_mask = if (assignment) |a| rt.fmt("{x:0>8}", .{a.mask}) else null,
                .assigned_diff = if (assignment) |a| a.diff else null,
                .share_hash = if (hash) |value| rt.fmt("{x:0>64}", .{std.mem.readInt(u256, &value, .little)}) else null,
                .share_target = if (assignment) |a| rt.fmt("{x:0>64}", .{a.target}) else null,
                .actual_diff = if (hash) |value| btc.difficulty(value) else null,
            });
        }
        return c.reject(id, code, message);
    }
    fn request(c: *Client, line: []const u8) !void {
        // A normal submit is parsed entirely in stack storage.
        var scratch: [16384]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const allocator = if (line.len <= 2048) fixed.allocator() else rt.alloc;
        var parsed = try rt.parse(allocator, line);
        defer parsed.deinit();
        const root = parsed.value;
        const id = rt.get(root, "id");
        const method = rt.str(rt.get(root, "method"));
        const params = rt.get(root, "params");
        if (root != .object or method.len == 0 or (id != .null and id != .integer and id != .string) or (id == .string and id.string.len > 128) or params != .array) {
            if (std.mem.eql(u8, method, "mining.submit")) {
                const fields = if (params == .array) params.array.items else &.{};
                return c.rejectShare(id, fields, 20, "Invalid request", "malformed_submit_request", null, null);
            }
            return c.reject(id, 20, "Invalid request");
        }
        const p = params.array.items;
        if (std.mem.eql(u8, method, "mining.subscribe")) {
            c.mutex.lock();
            if (c.subscribed) {
                c.mutex.unlock();
                return c.reject(id, 20, "Already subscribed");
            }
            if (p.len > 0 and p[0] != .string) {
                c.mutex.unlock();
                return c.reject(id, 20, "Invalid user agent");
            }
            if (p.len > 0) c.agent = Label.init(p[0].string);
            c.subscribed = true;
            const difficulty = c.diff;
            c.mutex.unlock();
            const s = c.server;
            s.mutex.lock();
            s.subscriptions += 1;
            rt.log("miner subscribe", .{
                .peer = c.stream.socket.address,
                .en1 = c.ex1_hex.text(),
                .ua = c.agent.text(),
                .difficulty = difficulty,
                .subscriptions = s.subscriptions,
            });
            s.mutex.unlock();
            return c.reply(id, .{ .{ .{ "mining.set_difficulty", c.ex1_hex.text() }, .{ "mining.notify", c.ex1_hex.text() } }, c.ex1_hex.text(), c.server.config.stratum.extranonce2_size });
        }
        if (std.mem.eql(u8, method, "mining.authorize")) {
            if (p.len < 1 or p[0] != .string or p[0].string.len == 0 or p[0].string.len > 128) return c.reject(id, 24, "Invalid worker name");
            for (p[0].string) |ch| if (ch < 32 or ch == 127) return c.reject(id, 24, "Invalid worker name");
            c.mutex.lock();
            if (!c.subscribed) {
                c.mutex.unlock();
                return c.reject(id, 25, "Subscribe first");
            }
            if (c.authorized) {
                c.mutex.unlock();
                return c.reject(id, 24, "Already authorized");
            }
            c.name = Label.init(p[0].string);
            c.server.stats.connect(c.id, c.name.text(), c.agent.text(), c.ex1_hex.text(), c.diff) catch |err| {
                c.mutex.unlock();
                return err;
            };
            // Queue authorization before allowing a concurrent broadcaster to queue work.
            const line_out = encodeJsonLine(.{ .id = id, .result = true, .@"error" = @as(?bool, null) }) catch |err| {
                c.mutex.unlock();
                return err;
            };
            c.pushLocked(.{ .bytes = line_out, .authorize = true });
            c.authorized = true;
            c.vardiff.reset(rt.mono());
            c.mutex.unlock();
            if (c.server.engine.acquire()) |j| {
                defer j.release();
                c.queueJob(j, true);
            }
            return;
        }
        if (std.mem.eql(u8, method, "mining.configure")) return c.configure(id, p);
        if (std.mem.eql(u8, method, "mining.suggest_difficulty")) {
            if (p.len != 1) return c.reject(id, 20, "Invalid difficulty");
            const value = rt.num(p[0], 0);
            if (!std.math.isFinite(value) or value <= 0) return c.reject(id, 20, "Invalid difficulty");
            c.mutex.lock();
            c.pending_diff = std.math.clamp(value, c.server.config.difficulty.min, c.server.config.difficulty.max);
            c.mutex.unlock();
            return c.reply(id, true);
        }
        if (std.mem.eql(u8, method, "mining.extranonce.subscribe") or std.mem.eql(u8, method, "mining.ping") or std.mem.eql(u8, method, "ping")) return c.reply(id, true);
        if (std.mem.eql(u8, method, "mining.submit")) return c.submitShare(id, p);
        return c.reject(id, 20, "Unsupported method");
    }
    fn configure(c: *Client, id: std.json.Value, params: []const std.json.Value) !void {
        if (params.len != 2 or params[0] != .array or params[1] != .object) return c.reject(id, 20, "Invalid configure parameters");
        var result: std.json.Value = .{ .object = .empty };
        defer result.object.deinit(rt.alloc);
        for (params[0].array.items) |extension| {
            if (extension != .string or extension.string.len == 0) return c.reject(id, 20, "Invalid extension name");
            try result.object.put(rt.alloc, extension.string, .{ .bool = false });
        }
        var text: [8]u8 = undefined;
        var negotiated: ?rolling.Negotiated = null;
        if (result.object.contains("version-rolling")) {
            if (result.object.contains("version-rolling.mask")) return c.reject(id, 20, "Conflicting extension name");
            const mask_value = rt.get(params[1], "version-rolling.mask");
            const requested = if (mask_value == .null) rolling.allowed else btc.parse32(rt.str(mask_value)) catch return c.reject(id, 20, "Invalid version mask");
            const min_value = rt.get(params[1], "version-rolling.min-bit-count");
            if (min_value != .null and min_value != .integer) return c.reject(id, 20, "Invalid min bit count");
            const min_bits = rt.int(min_value, 0);
            if (min_bits < 0 or min_bits > 32) return c.reject(id, 20, "Invalid min bit count");
            const choice = rolling.negotiate(requested, @intCast(min_bits), true);
            negotiated = choice;
            _ = try std.fmt.bufPrint(&text, "{x:0>8}", .{choice.mask});
            try result.object.put(rt.alloc, "version-rolling", .{ .bool = choice.enabled });
            try result.object.put(rt.alloc, "version-rolling.mask", .{ .string = &text });
        }
        c.mutex.lock();
        if (c.authorized) {
            c.mutex.unlock();
            return c.reject(id, 20, "Configure before authorization");
        }
        if (negotiated) |choice| {
            c.rolling = choice.enabled;
            c.negotiated_mask = choice.mask;
            c.advertised_mask = choice.mask;
        }
        c.mutex.unlock();
        try c.reply(id, result);
    }
    fn submitShare(c: *Client, id: std.json.Value, params: []const std.json.Value) !void {
        c.mutex.lock();
        const subscribed = c.subscribed;
        const authorized = c.authorized;
        c.mutex.unlock();
        if (!subscribed) return c.rejectShare(id, params, 25, "Not subscribed", "not_subscribed", null, null);
        if (!authorized) return c.rejectShare(id, params, 24, "Unauthorized", "unauthorized", null, null);
        if (c.server.engine.workPaused()) return c.rejectShare(id, params, 21, "Stale job", "stale_job", null, null);
        if (params.len < 5 or params.len > 6) return c.rejectShare(id, params, 20, "Invalid submit parameters", "invalid_submit_parameters", null, null);
        for (params) |p| if (p != .string) return c.rejectShare(id, params, 20, "Submit fields must be strings", "invalid_submit_field_type", null, null);
        if (!std.mem.eql(u8, params[0].string, c.name.text())) return c.rejectShare(id, params, 24, "Worker mismatch", "worker_mismatch", null, null);
        const job_text = params[1].string;
        if (job_text.len == 0 or job_text.len > 16) return c.rejectShare(id, params, 21, "Job not found", "invalid_job_id", null, null);
        const key = std.fmt.parseInt(u64, job_text, 16) catch return c.rejectShare(id, params, 21, "Job not found", "invalid_job_id", null, null);
        var en2: [8]u8 = undefined;
        const en2_len = c.server.config.stratum.extranonce2_size;
        btc.unhex(en2[0..en2_len], params[2].string) catch return c.rejectShare(id, params, 20, "Invalid extranonce2", "invalid_extranonce2", null, null);
        const time = btc.parse32(params[3].string) catch return c.rejectShare(id, params, 20, "Invalid ntime", "invalid_ntime", null, null);
        const nonce = btc.parse32(params[4].string) catch return c.rejectShare(id, params, 20, "Invalid nonce", "invalid_nonce", null, null);
        const version_bits = if (params.len == 6) btc.parse32(params[5].string) catch return c.rejectShare(id, params, 20, "Invalid version bits", "invalid_version_bits", null, null) else 0;
        c.mutex.lock();
        c.pruneLocked();
        var found: ?Assignment = null;
        for (c.assignments.items) |a| if (a.id == key) {
            found = a;
            _ = a.job.retain();
            break;
        };
        const retired = found == null and key != 0 and std.mem.indexOfScalar(u64, &c.retired_assignments, key) != null;
        c.mutex.unlock();
        const a = found orelse return c.rejectShare(id, params, 21, "Job not found", if (retired) "stale_job" else "unknown_job", null, null);
        defer a.job.release();
        if (params.len == 6 and !c.rolling) return c.rejectShare(id, params, 20, "Version bits outside mask", "unexpected_version_bits", a, null);
        if (version_bits & ~a.mask != 0) return c.rejectShare(id, params, 20, "Version bits outside mask", "version_bits_outside_mask", a, null);
        if (time < a.job.min_time) return c.rejectShare(id, params, 20, "Invalid block time", "ntime_too_old", a, null);
        if (time > @as(u64, @intCast(@divFloor(rt.now(), 1000))) + 7200) return c.rejectShare(id, params, 20, "Invalid block time", "ntime_too_new", a, null);
        const started = std.Io.Timestamp.now(rt.io, .awake).nanoseconds;
        var cb_buffer: [512]u8 = undefined;
        const cb = a.job.coinbaseWork(c.ex1[0..c.server.config.stratum.extranonce1_size], en2[0..en2_len], a.generation, &cb_buffer);
        const root = btc.merkle(cb, a.job.txs.branch);
        const h = btc.header(rolling.assemble(a.job.version, a.mask, version_bits), a.job.prev, root, time, a.job.bits, nonce);
        const hash = btc.hash(&h);
        const is_block = btc.meets(hash, a.job.target);
        if (a.job.fast) switch (c.server.engine.workStatus(a.job.id)) {
            .expired => return c.rejectShare(id, params, 21, "Job not found", "stale_job", a, hash),
            .block_only => if (!is_block) return c.rejectShare(id, params, 21, "Job not found", "stale_job", a, hash),
            .live => {},
        };
        const accepted = btc.meets(hash, a.target);
        // A consensus-valid block remains valid when the local share target is harder.
        if (!accepted and !is_block) return c.rejectShare(id, params, 23, "Low difficulty share", "low_difficulty", a, hash);
        c.mutex.lock();
        if (c.seen.contains(hash)) {
            c.mutex.unlock();
            return c.rejectShare(id, params, 22, "Duplicate share", "duplicate_share", a, hash);
        }
        if (c.seen.count() >= c.server.config.runtime.max_share_keys and !is_block) {
            c.mutex.unlock();
            c.rotate_requested = true;
            return c.rejectShare(id, params, 21, "Job not found", "share_tracking_capacity_exceeded", a, hash);
        }
        c.seen.put(hash, .{ .prev = a.job.prev }) catch |err| {
            c.mutex.unlock();
            return err;
        };
        c.mutex.unlock();
        if (is_block) {
            const block = try a.job.block(h, cb);
            const saved_id: std.json.Value = if (id == .string) .{ .string = rt.alloc.dupe(u8, id.string) catch |err| {
                rt.alloc.free(block);
                return err;
            } } else id;
            const receipt = c.server.submit.enqueue(block, a.job.height, .{ .agent = c.agent, .ex1 = c.ex1_hex }, c.server, Server.wakeReactor) catch |err| {
                rt.alloc.free(block);
                if (saved_id == .string) rt.alloc.free(saved_id.string);
                c.mutex.lock();
                _ = c.seen.remove(hash);
                c.mutex.unlock();
                if (err == error.DuplicateCandidate) return c.rejectShare(id, params, 22, "Duplicate share", "duplicate_share", a, hash);
                rt.errorLog("block enqueue failed", .{ .height = a.job.height, .reason = @errorName(err) });
                return c.rejectShare(id, params, 20, "Block submission unavailable", "block_submission_unavailable", a, hash);
            };
            c.block_reply = .{ .receipt = receipt, .id = saved_id, .hash = hash, .diff = a.diff, .elapsed = @intCast(@max(0, std.Io.Timestamp.now(rt.io, .awake).nanoseconds - started)) };
            return;
        }
        const elapsed: u64 = @intCast(@max(0, std.Io.Timestamp.now(rt.io, .awake).nanoseconds - started));
        try c.acceptShare(id, hash, a.diff, false, elapsed);
    }
    fn acceptShare(c: *Client, id: std.json.Value, hash: btc.Hash, diff: f64, is_block: bool, elapsed: u64) !void {
        c.server.stats.share(c.id, diff, btc.difficulty(hash), hash, is_block, elapsed);
        c.mutex.lock();
        c.vardiff.share(diff);
        if (c.seen.count() >= c.server.config.runtime.max_share_keys) c.rotate_requested = true;
        c.mutex.unlock();
        try c.reply(id, true);
    }
};

test "Stratum poller allocation failure requests process shutdown" {
    const os = @import("builtin").os.tag;
    if (os != .linux and os != .windows) return error.SkipZigTest;
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const was_stopping = rt.stopping.swap(false, .acq_rel);
    defer rt.stopping.store(was_stopping, .release);

    const config: Config = .{};
    var failing = std.testing.FailingAllocator.init(rt.alloc, .{ .fail_index = 0 });
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    server.poller = try net.Poller.init();
    const poller = &server.poller.?;
    if (os == .linux) {
        // epoll appends to the events list only once a socket is ready.
        poller.events.allocator = failing.allocator();
        try std.testing.expectEqual(@as(usize, 1), try net.write(poller.wake_write, "w"));
    } else {
        poller.afd.allocator = failing.allocator();
    }

    server.listening.store(true, .release);
    server.eventLoop();
    try std.testing.expect(failing.has_induced_failure);
    try std.testing.expect(server.reactor_failed);
    try std.testing.expect(rt.stopping.load(.acquire));
    try std.testing.expect(!server.listening.load(.acquire));
}

test "extranonce leasing continues beyond 4096 registered connections" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .extranonce1_size = 2, .max_connections = 1 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    const clients = try rt.alloc.alloc(Client, 5000);
    defer rt.alloc.free(clients);
    for (clients, 0..) |*client, index| {
        client.* = undefined;
        client.nonce = index;
        try server.clients.put(index, client);
    }
    server.next_extranonce = 4999;
    try std.testing.expectEqual(@as(u64, 5000), try server.nextExtranonceLocked());
}

test "extranonce leases remain unique until exhaustion and freed values are reused" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .extranonce1_size = 1 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    const clients = try rt.alloc.alloc(Client, 256);
    defer rt.alloc.free(clients);
    var used: [256]bool = @splat(false);
    for (clients, 0..) |*client, index| {
        const nonce = try server.nextExtranonceLocked();
        try std.testing.expect(!used[@intCast(nonce)]);
        used[@intCast(nonce)] = true;
        client.* = undefined;
        client.nonce = nonce;
        try server.clients.put(index, client);
    }
    try std.testing.expectError(error.ExtranonceExhausted, server.nextExtranonceLocked());
    const released = clients[12].nonce;
    try std.testing.expect(server.clients.remove(12));
    try std.testing.expectEqual(released, try server.nextExtranonceLocked());
}

test "eight-byte extranonce allocation wraps without overflowing" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .extranonce1_size = 8 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    server.next_extranonce = std.math.maxInt(u64);
    try std.testing.expectEqual(@as(u64, 0), try server.nextExtranonceLocked());
}

test "connection admission rejects clients before allocating per-client state" {
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .connection_limit = 2 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var placeholder: Client = undefined;

    try server.ensureClientCapacity();
    try server.clients.put(1, &placeholder);
    try server.ensureClientCapacity();
    try server.clients.put(2, &placeholder);
    try std.testing.expectError(error.ConnectionLimitReached, server.ensureClientCapacity());
    try std.testing.expectEqual(@as(usize, 2), server.clients.count());
}

test "client initialization frees its queue when extranonce formatting fails" {
    rt.io = std.testing.io;
    const base_allocator = rt.alloc;
    var failing = std.testing.FailingAllocator.init(base_allocator, .{ .fail_index = 1 });
    rt.alloc = failing.allocator();
    defer rt.alloc = base_allocator;
    const config: Config = .{};
    var server = Server.init(&config, undefined, undefined, undefined);

    try std.testing.expectError(error.OutOfMemory, Client.init(&server, undefined, 1, 1));
    try std.testing.expect(failing.has_induced_failure);
    try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
    try std.testing.expectEqual(failing.allocations, failing.deallocations);
    server.deinit();
}

test "reactor input buffering handles fragmented and pipelined requests with a fairness budget" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .send_queue_capacity = 128 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    try std.testing.expectEqual(@as(usize, 0), client.input.capacity);
    try client.input.appendSlice("{\"id\":1,\"method\":\"mining.");
    try client.consumeInput();
    try std.testing.expectEqual(@as(usize, 0), client.queue_len);
    try client.input.appendSlice("ping\",\"params\":[]}\n");
    for (0..69) |_| try client.input.appendSlice("{\"id\":2,\"method\":\"mining.ping\",\"params\":[]}\n");
    try client.consumeInput();
    try std.testing.expect(client.runnable and client.queue_len == 32);
    try client.consumeInput();
    try std.testing.expect(client.runnable and client.queue_len == 64);
    try client.consumeInput();
    try std.testing.expect(!client.runnable and client.queue_len == 70);
    try std.testing.expectEqual(@as(usize, 0), client.input.items.len);
    try std.testing.expect(client.input.capacity < config.stratum.max_message_bytes);
}

test "reactor input buffering enforces the existing per-message byte limit" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .max_message_bytes = 1024 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    const oversized: [1024]u8 = @splat('x');
    try client.input.appendSlice(&oversized);
    try std.testing.expectError(error.MessageTooLarge, client.consumeInput());
}

test "batched requests pause at response capacity instead of disconnecting" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .send_queue_capacity = 4 } };
    var stats = Metrics.init();
    defer stats.deinit();
    var server = Server.init(&config, undefined, &stats, undefined);
    defer server.deinit();
    server.poller = try net.Poller.init();
    var client = try Client.init(&server, server.poller.?.wake_read, 1, 1);
    defer client.deinit();
    for (0..8) |_| try client.input.appendSlice("{\"id\":1,\"method\":\"mining.ping\",\"params\":[]}\n");
    try client.consumeInput();
    try std.testing.expect(!client.closed.load(.acquire));
    try std.testing.expectEqual(@as(usize, 4), client.queue_len);
    try std.testing.expect(client.input.items.len > 0);
}

test "network cap applies below configured minimum and is lifted on a harder template" {
    const fixtures = @import("job_tests.zig");
    const config = fixtures.setup();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const first = try Job.fromGbt(&config, parsed.value, 1, null, "test");
    defer first.release();
    first.publication = 1;
    const harder = try Job.empty(&config, 2, 103, first.version, 0x1a00ffff, first.time, first.min_time, @splat(1), "peer");
    defer harder.release();
    harder.publication = 2;
    var engine = Engine.init(&config, undefined);
    defer engine.deinit();
    engine.current = first;
    engine.online = true;
    try engine.entries.append(.{ .job = first.retain() });
    try engine.entries.append(.{ .job = harder.retain() });
    var stats = Metrics.init();
    defer stats.deinit();
    var server = Server.init(&config, &engine, &stats, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    client.authorized = true;
    const capped = (try client.prepareJob(.{ .job = first, .clean = true })).?;
    defer rt.alloc.free(capped.bytes);
    var lines = std.mem.splitScalar(u8, capped.bytes, '\n');
    var message = try rt.parse(rt.alloc, lines.next().?);
    defer message.deinit();
    const wire = rt.num(rt.get(message.value, "params").array.items[0], 0);
    try std.testing.expect(wire > 0 and wire < config.difficulty.min);
    try std.testing.expect(try btc.shareTarget(wire) >= first.target);
    try std.testing.expectEqual(try btc.shareTarget(wire), client.assignments.items[0].target);
    client.finishJob(capped.job.?);

    // A suggestion that is still capped should not send redundant work.
    try client.request(
        \\{"id":1,"method":"mining.suggest_difficulty","params":[4096]}
    );
    try std.testing.expect(try client.prepareJob(.{ .job = first, .clean = false }) == null);
    // While the network is easier than the configured minimum, an idle
    // VarDiff window cannot produce a valid lower setting.
    client.vardiff.reset(rt.mono() - 60_000);
    client.maintenance();
    try std.testing.expect(try client.prepareJob(.{ .job = first, .clean = false }) == null);
    engine.current = harder;
    const restored = (try client.prepareJob(.{ .job = harder, .clean = true })).?;
    defer rt.alloc.free(restored.bytes);
    try std.testing.expect(restored.job.?.difficulty_changed);
    try std.testing.expectEqual(@as(f64, 4096), restored.job.?.diff);
    try std.testing.expectEqual(try btc.shareTarget(wire), client.assignments.items[0].target);
}

test "configure reports every extension exactly once and escapes unknown names" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{};
    var stats = Metrics.init();
    defer stats.deinit();
    var server = Server.init(&config, undefined, &stats, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    try client.request(
        \\{"id":1,"method":"mining.configure","params":[["minimum-difficulty","version-rolling","x\"y","minimum-difficulty"],{"version-rolling.mask":"00002000"}]}
    );
    var response = try rt.parse(rt.alloc, client.queue[0].bytes);
    defer response.deinit();
    const result = rt.get(response.value, "result");
    try std.testing.expectEqual(@as(usize, 4), result.object.count());
    try std.testing.expect(!rt.boolean(rt.get(result, "minimum-difficulty"), true));
    try std.testing.expect(!rt.boolean(rt.get(result, "x\"y"), true));
    try std.testing.expect(rt.boolean(rt.get(result, "version-rolling"), false));
    try std.testing.expectEqualStrings("00002000", rt.str(rt.get(result, "version-rolling.mask")));
}

test "new template is delivered after a larger connection assignment ID" {
    const fixtures = @import("job_tests.zig");
    const config = fixtures.setup();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const job = try Job.fromGbt(&config, parsed.value, 2, null, "test");
    defer job.release();
    job.publication = 2;
    job.template_clean = true;
    var engine = Engine.init(&config, undefined);
    defer engine.deinit();
    engine.current = job;
    engine.online = true;
    engine.counter.store(100, .monotonic);
    try engine.entries.append(.{ .job = job.retain() });
    var stats = Metrics.init();
    defer stats.deinit();
    var server = Server.init(&config, &engine, &stats, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    client.authorized = true;
    client.last_template = 1;
    client.last_sent = 100;
    // The local refresh can acquire this template before its broadcast callback.
    const output = (try client.prepareJob(.{ .job = job, .clean = false })).?;
    defer rt.alloc.free(output.bytes);
    try std.testing.expect(output.job.?.id > 100);
    try std.testing.expectEqual(@as(u64, 2), output.job.?.publication);
    try std.testing.expect(output.job.?.clean);
    client.finishJob(output.job.?);
    try std.testing.expectEqual(@as(u64, 2), client.last_template);
}

test "rotation allocation failure preserves the previous assignment and duplicate record" {
    const fixtures = @import("job_tests.zig");
    const config = fixtures.setup();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const job = try Job.fromGbt(&config, parsed.value, 1, null, "test");
    defer job.release();
    job.publication = 1;
    var engine = Engine.init(&config, undefined);
    defer engine.deinit();
    engine.current = job;
    engine.online = true;
    engine.counter.store(1, .monotonic);
    try engine.entries.append(.{ .job = job.retain() });
    var stats = Metrics.init();
    defer stats.deinit();
    var server = Server.init(&config, &engine, &stats, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    client.authorized = true;
    const first = (try client.prepareJob(.{ .job = job, .clean = true })).?;
    defer rt.alloc.free(first.bytes);
    client.finishJob(first.job.?);
    const hash: btc.Hash = @splat(1);
    try client.seen.put(hash, .{ .prev = job.prev });
    client.rotate_requested = true;
    var failing = std.testing.FailingAllocator.init(rt.alloc, .{ .fail_index = 0 });
    const allocator = rt.alloc;
    rt.alloc = failing.allocator();
    defer rt.alloc = allocator;
    try std.testing.expectError(error.OutOfMemory, client.prepareJob(.{ .job = job, .clean = false }));
    try std.testing.expectEqual(@as(u64, 0), client.generation);
    try std.testing.expectEqual(@as(usize, 1), client.assignments.items.len);
    try std.testing.expect(client.seen.contains(hash));
    try std.testing.expect(client.rotate_requested);
}

test "coalesced pending jobs retain a clean boundary without growing the response queue" {
    const fixtures = @import("job_tests.zig");
    const config = fixtures.setup();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const first = try Job.fromGbt(&config, parsed.value, 1, null, "test");
    defer first.release();
    const latest = try first.reissue(2);
    defer latest.release();
    first.publication = 1;
    latest.publication = 2;
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    client.authorized = true;
    client.subscribed = true;
    client.queueJob(first, true);
    client.queueJob(latest, false);
    client.queueJob(first, false);
    try std.testing.expect(client.pending_job.?.job == latest);
    try std.testing.expect(client.pending_job.?.clean);
    try std.testing.expectEqual(@as(usize, 0), client.queue_len);
}

test "expired ordinary job output reports job write timeout instead of clean timeout" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{};
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    client.output = .{ .bytes = try rt.alloc.dupe(u8, "pending"), .deadline = rt.mono() - 1, .job = .{ .id = 1, .publication = 1, .clean = false, .mask_changed = false, .difficulty_changed = false, .diff = 1 } };
    try std.testing.expectError(error.JobWriteTimeout, client.flush());
    client.output.?.job.?.clean = true;
    try std.testing.expectError(error.CleanBroadcastTimeout, client.flush());
    client.output.?.job = null;
    try std.testing.expectError(error.Timeout, client.flush());
}

test "pending work rotation survives RPC outage without preventing error responses" {
    const fixtures = @import("job_tests.zig");
    const config = fixtures.setup();
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const job = try Job.fromGbt(&config, parsed.value, 1, null, "test");
    defer job.release();
    job.publication = 1;
    var engine = Engine.init(&config, undefined);
    defer engine.deinit();
    engine.current = job;
    engine.online = true;
    engine.counter.store(1, .monotonic);
    try engine.entries.append(.{ .job = job.retain() });
    var stats = Metrics.init();
    defer stats.deinit();
    var server = Server.init(&config, &engine, &stats, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    client.authorized = true;
    const first = (try client.prepareJob(.{ .job = job, .clean = true })).?;
    defer rt.alloc.free(first.bytes);
    client.finishJob(first.job.?);
    engine.online = false;
    client.maintenance();
    try std.testing.expect(client.rotate_requested);
    try std.testing.expect(client.canConsume());
    engine.online = true;
    try std.testing.expect(!client.canConsume());
    const resumed = (try client.prepareJob(.{ .job = job, .clean = true })).?;
    defer rt.alloc.free(resumed.bytes);
    try std.testing.expectEqual(@as(u64, 1), client.generation);
    try std.testing.expect(!client.rotate_requested);
    try std.testing.expect(resumed.job.?.clean);
}

test "normal share reply succeeds with one allocation available" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{};
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    const allocator = rt.alloc;
    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 1 });
    rt.alloc = failing.allocator();
    defer rt.alloc = allocator;

    try client.reply(.{ .integer = 1 }, true);
    try std.testing.expect(!failing.has_induced_failure);
    try std.testing.expectEqual(@as(usize, 1), client.queue_len);
    try std.testing.expectEqualStrings("{\"id\":1,\"result\":true,\"error\":null}\n", client.queue[client.queue_head].bytes);
}

test "reply allocation failure returns OutOfMemory without queuing a partial response" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{};
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    const allocator = rt.alloc;
    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 0 });
    rt.alloc = failing.allocator();
    defer rt.alloc = allocator;
    try std.testing.expectError(error.OutOfMemory, client.reply(.{ .integer = 1 }, true));
    try std.testing.expectEqual(@as(usize, 0), client.queue_len);
}

test "direct receive preserves a fragmented tail across compaction WouldBlock and EOF" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const address = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(rt.io, .{ .reuse_address = true });
    defer listener.deinit(rt.io);
    const sender = try rt.connect("127.0.0.1", listener.socket.address.getPort(), 1000);
    var sender_open = true;
    defer if (sender_open) rt.close(sender);
    const receiver = try listener.accept(rt.io);
    defer rt.close(receiver);
    try net.nonblocking(receiver);
    var poller = try net.Poller.init();
    defer poller.deinit();
    try poller.watch(1, receiver, true, false);
    const config: Config = .{ .stratum = .{ .max_message_bytes = 1024 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, receiver, 1, 1);
    defer client.deinit();
    try client.input.ensureTotalCapacityPrecise(1024);
    try client.input.appendSlice("{\"id\":1,\"method\":\"mining.ping\",\"params\":[]}\n{\"id\":2,\"method\":\"mining.ping\",\"params\":[");
    try client.input.appendNTimes(' ', 1024 - client.input.items.len);
    try client.consumeInput();
    try std.testing.expectEqual(@as(usize, 1), client.queue_len);
    try rt.write(sender, "]}\n", 1000);
    try std.testing.expect((try poller.wait(1000)).len > 0);
    try client.receive();
    try std.testing.expectEqual(@as(usize, 2), client.queue_len);
    var response = try rt.parse(rt.alloc, client.queue[(client.queue_head + 1) % client.queue.len].bytes);
    defer response.deinit();
    try std.testing.expectEqual(@as(i64, 2), rt.int(rt.get(response.value, "id"), -1));
    try std.testing.expectEqual(@as(usize, 0), client.input.items.len);
    try client.receive();
    try std.testing.expectEqual(@as(usize, 0), client.input.items.len);
    rt.close(sender);
    sender_open = false;
    try std.testing.expect((try poller.wait(1000)).len > 0);
    try std.testing.expectError(error.EndOfStream, client.receive());
    try std.testing.expectEqual(@as(usize, 0), client.input.items.len);
}

test "queued reply owns escaped request IDs after request storage is reused" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{};
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    var scratch: [4096]u8 = undefined;
    {
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        var request = try rt.parse(fixed.allocator(), "{\"id\":\"quoted\\\"worker\\\\\\n\"}");
        defer request.deinit();
        try client.reply(rt.get(request.value, "id"), true);
    }
    @memset(&scratch, 0xa5);
    const line = client.queue[client.queue_head].bytes;
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, line, "\n"));
    var response = try rt.parse(rt.alloc, line);
    defer response.deinit();
    try std.testing.expectEqualStrings("quoted\"worker\\\n", rt.str(rt.get(response.value, "id")));
}

test "response backpressure resumes at the next unconsumed request exactly once" {
    rt.io = std.testing.io;
    rt.alloc = std.testing.allocator;
    const config: Config = .{ .stratum = .{ .send_queue_capacity = 4 } };
    var server = Server.init(&config, undefined, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    for (1..7) |id| try client.input.print("{{\"id\":{d},\"method\":\"mining.ping\",\"params\":[]}}\n", .{id});
    try client.consumeInput();
    try std.testing.expectEqual(@as(usize, 4), client.queue_len);
    Client.releaseFrame(client.queue[client.queue_head]);
    client.queue_head = (client.queue_head + 1) % client.queue.len;
    client.queue_len -= 1;
    try client.consumeInput();
    try std.testing.expectEqual(@as(usize, 4), client.queue_len);
    const last = client.queue[(client.queue_head + client.queue_len - 1) % client.queue.len];
    var response = try rt.parse(rt.alloc, last.bytes);
    defer response.deinit();
    try std.testing.expectEqual(@as(i64, 5), rt.int(rt.get(response.value, "id"), -1));
    try std.testing.expect(!client.closed.load(.acquire));
}

test "duplicate cleanup retains shared previous blocks and retries allocation failure" {
    const fixtures = @import("job_tests.zig");
    const config = fixtures.setup();
    const allocator = rt.alloc;
    var failing = std.testing.FailingAllocator.init(allocator, .{});
    rt.alloc = failing.allocator();
    defer rt.alloc = allocator;
    var parsed = try fixtures.template();
    defer parsed.deinit();
    const first = try Job.fromGbt(&config, parsed.value, 1, null, "test");
    defer first.release();
    const second = try first.reissue(2);
    defer second.release();
    second.prev = @splat(2);
    var engine = Engine.init(&config, undefined);
    defer engine.deinit();
    engine.current = second;
    engine.online = true;
    try engine.entries.append(.{ .job = first.retain() });
    try engine.entries.append(.{ .job = second.retain() });
    var server = Server.init(&config, &engine, undefined, undefined);
    defer server.deinit();
    var client = try Client.init(&server, undefined, 1, 1);
    defer client.deinit();
    try client.assignments.append(.{ .id = 1, .generation = 0, .job = first.retain(), .diff = 1, .target = std.math.maxInt(u256), .mask = 0, .expires = 0 });
    try client.assignments.append(.{ .id = 2, .generation = 0, .job = first.retain(), .diff = 1, .target = std.math.maxInt(u256), .mask = 0 });
    try client.assignments.append(.{ .id = 3, .generation = 0, .job = second.retain(), .diff = 1, .target = std.math.maxInt(u256), .mask = 0 });
    const old_hash: btc.Hash = @splat(3);
    const live_hash: btc.Hash = @splat(4);
    try client.seen.put(old_hash, .{ .prev = first.prev });
    try client.seen.put(live_hash, .{ .prev = second.prev });
    client.pruneLocked();
    try std.testing.expect(client.seen.contains(old_hash));

    client.assignments.items[0].expires = 0;
    failing.fail_index = failing.alloc_index;
    client.pruneLocked();
    try std.testing.expect(failing.has_induced_failure);
    try std.testing.expect(client.seen.contains(old_hash));
    failing.fail_index = std.math.maxInt(usize);
    client.pruneLocked();
    try std.testing.expect(!client.seen.contains(old_hash));
    try std.testing.expect(client.seen.contains(live_hash));
}
