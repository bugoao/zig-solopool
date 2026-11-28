const std = @import("std");
const rt = @import("runtime.zig");
const btc = @import("bitcoin.zig");
const Config = @import("config.zig").Config;
const Engine = @import("engine.zig").Engine;
const Job = @import("job.zig").Job;
const Metrics = @import("metrics.zig").Metrics;
const Label = @import("metrics.zig").Label;
const Submitter = @import("submit.zig").Submitter;
const VarDiff = @import("vardiff.zig").State;
const rolling = @import("version_rolling.zig");

const Assignment = struct { job: *Job, diff: f64, target: u256, mask: u32, expires: i64 = std.math.maxInt(i64) };
const JobFrame = struct { job: *Job, clean: bool, enqueued: i64 };
const Frame = union(enum) { text: []u8, job: JobFrame };
const Seen = struct { prev: btc.Hash };

pub const Server = struct {
    config: *const Config,
    engine: *Engine,
    stats: *Metrics,
    submit: *Submitter,
    mutex: rt.Mutex = .{},
    clients: std.AutoHashMap(u64, *Client),
    listener: ?std.Io.net.Server = null,
    thread: ?std.Thread = null,
    next_extranonce: u64 = 0,
    listening: std.atomic.Value(bool) = .init(false),

    pub fn init(c: *const Config, e: *Engine, m: *Metrics, s: *Submitter) Server {
        return .{ .config = c, .engine = e, .stats = m, .submit = s, .clients = std.AutoHashMap(u64, *Client).init(rt.alloc) };
    }
    pub fn start(s: *Server) !void {
        const address = try std.Io.net.IpAddress.parse(s.config.stratum.listen_addr, s.config.stratum.listen_port);
        s.listener = try address.listen(rt.io, .{ .reuse_address = true });
        s.engine.notify_context = s;
        s.engine.notify = broadcast;
        s.listening.store(true, .release);
        s.thread = try std.Thread.spawn(.{ .stack_size = 512 * 1024 }, acceptLoop, .{s});
        rt.log("stratum_listening", .{ .host = s.config.stratum.listen_addr, .port = s.config.stratum.listen_port });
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
        s.mutex.lock();
        var it = s.clients.valueIterator();
        while (it.next()) |c| c.*.stop();
        s.mutex.unlock();
        while (true) {
            s.mutex.lock();
            const count = s.clients.count();
            s.mutex.unlock();
            if (count == 0) break;
            rt.sleep(10);
        }
        if (s.listener) |*listener| {
            listener.deinit(rt.io);
            s.listener = null;
        }
    }
    pub fn deinit(s: *Server) void {
        s.clients.deinit();
    }
    fn broadcast(context: *anyopaque, j: *Job, clean: bool) void {
        const s: *Server = @ptrCast(@alignCast(context));
        s.mutex.lock();
        defer s.mutex.unlock();
        var it = s.clients.valueIterator();
        while (it.next()) |c| c.*.queueJob(j, clean);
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
            s.acceptClient(stream) catch |err| {
                rt.close(stream);
                rt.log("stratum_connection_failed", .{ .reason = @errorName(err) });
            };
        }
    }
    fn acceptClient(s: *Server, stream: rt.Stream) !void {
        s.mutex.lock();
        defer s.mutex.unlock();
        if (s.clients.count() >= s.config.stratum.max_connections) return error.ConnectionLimit;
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
        const thread = try std.Thread.spawn(.{ .stack_size = 512 * 1024 }, Client.run, .{c});
        thread.detach();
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
    wake: std.Io.Condition = .init,
    closed: std.atomic.Value(bool) = .init(false),
    queue: []Frame,
    queue_head: usize = 0,
    queue_len: usize = 0,
    assignments: rt.List(Assignment),
    seen: std.AutoHashMap(btc.Hash, Seen),
    subscribed: bool = false,
    authorized: bool = false,
    diff: f64,
    pending_diff: ?f64 = null,
    rolling: bool = false,
    negotiated_mask: u32 = 0,
    advertised_mask: u32 = 0,
    vardiff: VarDiff = .{},
    last_sent: u64 = 0,
    started: i64,
    writer: ?std.Thread = null,

    fn init(server: *Server, stream: rt.Stream, id: u64, nonce: u64) !Client {
        var c: Client = .{ .server = server, .stream = stream, .id = id, .nonce = nonce, .queue = try rt.alloc.alloc(Frame, server.config.stratum.send_queue_capacity), .assignments = rt.List(Assignment).init(rt.alloc), .seen = std.AutoHashMap(btc.Hash, Seen).init(rt.alloc), .diff = server.config.difficulty.default, .started = rt.mono() };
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
        for (0..c.queue_len) |i| releaseFrame(c.queue[(c.queue_head + i) % c.queue.len]);
        rt.alloc.free(c.queue);
    }
    fn releaseFrame(frame: Frame) void {
        switch (frame) {
            .text => |text| rt.alloc.free(text),
            .job => |j| j.job.release(),
        }
    }
    fn stop(c: *Client) void {
        if (!c.closed.swap(true, .acq_rel)) {
            rt.shutdown(c.stream);
            c.wake.broadcast(rt.io);
        }
    }
    fn stopSlow(c: *Client, reason: []const u8) void {
        if (!c.closed.swap(true, .acq_rel)) {
            c.server.stats.slowDisconnect();
            rt.shutdown(c.stream);
            c.wake.broadcast(rt.io);
            rt.log("slow_miner_disconnected", .{ .session = c.id, .reason = reason });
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
        c.wake.signal(rt.io);
    }
    fn queueJob(c: *Client, j: *Job, clean: bool) void {
        c.mutex.lock();
        defer c.mutex.unlock();
        if (!c.authorized or !c.subscribed or c.closed.load(.acquire)) return;
        c.pushLocked(.{ .job = .{ .job = j.retain(), .clean = clean, .enqueued = rt.mono() } });
    }
    fn send(c: *Client, value: anytype) !void {
        const json = try rt.json(rt.alloc, value);
        defer rt.alloc.free(json);
        const line = try std.fmt.allocPrint(rt.alloc, "{s}\n", .{json});
        c.mutex.lock();
        defer c.mutex.unlock();
        c.pushLocked(.{ .text = line });
    }
    fn reply(c: *Client, id: std.json.Value, result: anytype) !void {
        try c.send(.{ .id = id, .result = result, .@"error" = @as(?bool, null) });
    }
    fn reject(c: *Client, id: std.json.Value, code: u8, message: []const u8) !void {
        c.server.stats.reject(c.id, code);
        try c.send(.{ .id = id, .result = false, .@"error" = .{ code, message, @as(?bool, null) } });
    }
    fn run(c: *Client) void {
        defer {
            c.stop();
            if (c.writer) |t| t.join();
            c.server.stats.disconnect(c.id);
            // Keep registration until both threads and socket cleanup finish.
            const s = c.server;
            rt.close(c.stream);
            s.mutex.lock();
            _ = s.clients.remove(c.id);
            c.deinit();
            rt.alloc.destroy(c);
            s.mutex.unlock();
        }
        c.writer = std.Thread.spawn(.{ .stack_size = 512 * 1024 }, writerLoop, .{c}) catch return;
        c.readLoop() catch |err| {
            if (rt.debug) rt.log("miner_disconnected", .{ .session = c.id, .reason = @errorName(err) });
        };
    }
    fn readLoop(c: *Client) !void {
        const buffer = try rt.alloc.alloc(u8, c.server.config.stratum.max_message_bytes + 1);
        defer rt.alloc.free(buffer);
        var used: usize = 0;
        while (!c.closed.load(.acquire) and !rt.stopping.load(.acquire)) {
            c.maintenance();
            c.mutex.lock();
            const authorized = c.authorized;
            c.mutex.unlock();
            if (!authorized and c.server.config.stratum.idle_timeout_secs != 0 and rt.mono() - c.started > @as(i64, c.server.config.stratum.idle_timeout_secs) * 1000) return error.HandshakeTimeout;
            const n = rt.read(c.stream, buffer[used..], 200) catch |err| {
                if (err == error.Timeout) continue;
                return err;
            };
            if (n == 0) return;
            used += n;
            var offset: usize = 0;
            while (std.mem.indexOfScalar(u8, buffer[offset..used], '\n')) |index| {
                const line = std.mem.trim(u8, buffer[offset..][0..index], "\r ");
                if (line.len > 0) try c.request(line);
                offset += index + 1;
                if (c.closed.load(.acquire)) return;
            }
            if (offset > 0) {
                std.mem.copyForwards(u8, buffer[0 .. used - offset], buffer[offset..used]);
                used -= offset;
            }
            if (used >= c.server.config.stratum.max_message_bytes) return error.MessageTooLarge;
        }
    }
    fn maintenance(c: *Client) void {
        c.mutex.lock();
        defer c.mutex.unlock();
        c.pruneLocked();
        if (c.authorized) if (c.vardiff.evaluate(c.server.config.difficulty, c.diff, rt.mono())) |next| {
            c.pending_diff = next;
            c.server.engine.assignment_refresh_requested.store(true, .release);
        };
    }
    fn pruneLocked(c: *Client) void {
        var i: usize = 0;
        while (i < c.assignments.items.len) {
            const a = c.assignments.items[i];
            if (a.expires <= rt.mono() or !c.server.engine.live(a.job.id)) {
                const old = c.assignments.orderedRemove(i);
                old.job.release();
            } else i += 1;
        }
        var keys = rt.List(btc.Hash).init(rt.alloc);
        defer keys.deinit();
        var it = c.seen.iterator();
        while (it.next()) |entry| {
            var alive = false;
            for (c.assignments.items) |a| {
                if (std.mem.eql(u8, &a.job.prev, &entry.value_ptr.prev)) {
                    alive = true;
                    break;
                }
            }
            if (!alive) keys.append(entry.key_ptr.*) catch {};
        }
        for (keys.items) |key| _ = c.seen.remove(key);
    }
    fn writerLoop(c: *Client) void {
        while (!c.closed.load(.acquire) and !rt.stopping.load(.acquire)) {
            c.mutex.lock();
            while (c.queue_len == 0 and !c.closed.load(.acquire) and !rt.stopping.load(.acquire)) c.wake.waitTimeout(rt.io, &c.mutex.inner, rt.timeout(200)) catch {};
            if (c.queue_len == 0) {
                c.mutex.unlock();
                continue;
            }
            const frame = c.queue[c.queue_head];
            c.queue_head = (c.queue_head + 1) % c.queue.len;
            c.queue_len -= 1;
            c.mutex.unlock();
            defer releaseFrame(frame);
            switch (frame) {
                .text => |text| rt.write(c.stream, text, @as(i64, c.server.config.stratum.write_timeout_secs) * 1000) catch |err| {
                    if (err == error.Timeout) c.stopSlow("WriteTimeout") else c.stop();
                    return;
                },
                .job => |job| c.writeJob(job) catch |err| {
                    if (err == error.Timeout or err == error.CleanBroadcastTimeout) c.stopSlow(@errorName(err)) else c.stop();
                    return;
                },
            }
        }
    }
    fn writeJob(c: *Client, frame: JobFrame) !void {
        const j = frame.job;
        if (!c.server.engine.live(j.id)) return;
        c.mutex.lock();
        if (c.last_sent >= j.id or !c.authorized) {
            c.mutex.unlock();
            return;
        }
        c.pruneLocked();
        const max_assignments = @as(usize, c.server.config.runtime.keep_old_jobs) + c.server.config.runtime.max_retired_jobs + 2;
        if (c.assignments.items.len >= max_assignments) {
            c.mutex.unlock();
            return error.AssignmentCapacity;
        }
        const diff = c.pending_diff orelse c.diff;
        const mask = if (c.rolling) rolling.effective(c.negotiated_mask, j.required) else 0;
        const mask_changed = c.rolling and mask != c.advertised_mask;
        const changed = diff != c.diff;
        c.assignments.append(.{ .job = j.retain(), .diff = diff, .target = try btc.shareTarget(diff), .mask = mask }) catch |err| {
            j.release();
            c.mutex.unlock();
            return err;
        };
        c.diff = diff;
        c.pending_diff = null;
        c.advertised_mask = mask;
        if (changed) c.vardiff.reset(rt.mono());
        c.mutex.unlock();
        var output = rt.List(u8).init(rt.alloc);
        defer output.deinit();
        if (changed or c.last_sent == 0) try output.print("{{\"id\":null,\"method\":\"mining.set_difficulty\",\"params\":[{d}]}}\n", .{diff});
        if (mask_changed) try output.print("{{\"id\":null,\"method\":\"mining.set_version_mask\",\"params\":[\"{x:0>8}\"]}}\n", .{mask});
        const clean = frame.clean or mask_changed or c.last_sent == 0;
        try output.appendSlice(if (clean) j.notify_clean else j.notify_continue);
        const timeout_ms = if (clean) @min(@as(i64, c.server.config.stratum.write_timeout_secs) * 1000, c.server.config.stratum.clean_broadcast_timeout_ms) else @as(i64, c.server.config.stratum.write_timeout_secs) * 1000;
        const remaining = timeout_ms - (rt.mono() - frame.enqueued);
        if (remaining <= 0) return error.CleanBroadcastTimeout;
        try rt.write(c.stream, output.items, remaining);
        c.mutex.lock();
        c.last_sent = j.id;
        if (clean) for (c.assignments.items) |*a| {
            if (a.job.id != j.id) a.expires = if (mask_changed) 0 else @min(a.expires, rt.mono() + c.server.config.stratum.late_share_grace_ms);
        };
        c.mutex.unlock();
        c.server.stats.setDiff(c.id, diff);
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
        if (root != .object or method.len == 0 or (id != .null and id != .integer and id != .string) or (id == .string and id.string.len > 128) or params != .array) return c.reject(id, 20, "Invalid request");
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
            c.mutex.unlock();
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
            try c.server.stats.connect(c.id, c.name.text(), c.agent.text(), c.ex1_hex.text(), c.diff);
            // Queue authorization before allowing a concurrent broadcaster to queue work.
            const response = try rt.json(rt.alloc, .{ .id = id, .result = true, .@"error" = @as(?bool, null) });
            defer rt.alloc.free(response);
            c.pushLocked(.{ .text = try std.fmt.allocPrint(rt.alloc, "{s}\n", .{response}) });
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
            const authorized = c.authorized;
            c.mutex.unlock();
            if (authorized) c.server.engine.assignment_refresh_requested.store(true, .release);
            return c.reply(id, true);
        }
        if (std.mem.eql(u8, method, "mining.extranonce.subscribe") or std.mem.eql(u8, method, "mining.ping") or std.mem.eql(u8, method, "ping")) return c.reply(id, true);
        if (std.mem.eql(u8, method, "mining.submit")) return c.submitShare(id, p);
        return c.reject(id, 20, "Unsupported method");
    }
    fn configure(c: *Client, id: std.json.Value, params: []const std.json.Value) !void {
        if (params.len != 2 or params[0] != .array or params[1] != .object) return c.reject(id, 20, "Invalid configure parameters");
        var requested: u32 = 0x1fffe000;
        var enabled = false;
        for (params[0].array.items) |extension| {
            if (extension == .string and std.mem.eql(u8, extension.string, "version-rolling")) enabled = true;
        }
        const mask_value = rt.get(params[1], "version-rolling.mask");
        if (mask_value != .null) requested = btc.parse32(rt.str(mask_value)) catch return c.reject(id, 20, "Invalid version mask");
        const min_value = rt.get(params[1], "version-rolling.min-bit-count");
        if (min_value != .null and min_value != .integer) return c.reject(id, 20, "Invalid min bit count");
        const min_bits = rt.int(min_value, 0);
        if (min_bits < 0 or min_bits > 32) return c.reject(id, 20, "Invalid min bit count");
        const negotiated = rolling.negotiate(requested, @intCast(min_bits), enabled);
        const mask = negotiated.mask;
        enabled = negotiated.enabled;
        c.mutex.lock();
        if (c.authorized) {
            c.mutex.unlock();
            return c.reject(id, 20, "Configure before authorization");
        }
        c.rolling = enabled;
        c.negotiated_mask = if (enabled) mask else 0;
        c.advertised_mask = c.negotiated_mask;
        c.mutex.unlock();
        var text: [8]u8 = undefined;
        _ = try std.fmt.bufPrint(&text, "{x:0>8}", .{if (enabled) mask else @as(u32, 0)});
        try c.reply(id, .{ .@"version-rolling" = enabled, .@"version-rolling.mask" = text[0..] });
    }
    fn submitShare(c: *Client, id: std.json.Value, params: []const std.json.Value) !void {
        c.mutex.lock();
        const subscribed = c.subscribed;
        const authorized = c.authorized;
        c.mutex.unlock();
        if (!subscribed) return c.reject(id, 25, "Not subscribed");
        if (!authorized) return c.reject(id, 24, "Unauthorized");
        if (params.len < 5 or params.len > 6) return c.reject(id, 20, "Invalid submit parameters");
        for (params) |p| if (p != .string) return c.reject(id, 20, "Submit fields must be strings");
        if (!std.mem.eql(u8, params[0].string, c.name.text())) return c.reject(id, 24, "Worker mismatch");
        const job_text = params[1].string;
        if (job_text.len == 0 or job_text.len > 16) return c.reject(id, 21, "Job not found");
        const key = std.fmt.parseInt(u64, job_text, 16) catch return c.reject(id, 21, "Job not found");
        var en2: [8]u8 = undefined;
        const en2_len = c.server.config.stratum.extranonce2_size;
        btc.unhex(en2[0..en2_len], params[2].string) catch return c.reject(id, 20, "Invalid extranonce2");
        const time = btc.parse32(params[3].string) catch return c.reject(id, 20, "Invalid ntime");
        const nonce = btc.parse32(params[4].string) catch return c.reject(id, 20, "Invalid nonce");
        const version_bits = if (params.len == 6) btc.parse32(params[5].string) catch return c.reject(id, 20, "Invalid version bits") else 0;
        c.mutex.lock();
        c.pruneLocked();
        var found: ?Assignment = null;
        for (c.assignments.items) |a| if (a.job.id == key) {
            found = a;
            _ = a.job.retain();
            break;
        };
        c.mutex.unlock();
        const a = found orelse return c.reject(id, 21, "Job not found");
        defer a.job.release();
        if (version_bits & ~a.mask != 0 or (params.len == 6 and !c.rolling)) return c.reject(id, 20, "Version bits outside mask");
        if (time < a.job.min_time or time > @as(u64, @intCast(@divFloor(rt.now(), 1000))) + 7200) return c.reject(id, 20, "Invalid block time");
        const started = std.Io.Timestamp.now(rt.io, .awake).nanoseconds;
        var cb_buffer: [512]u8 = undefined;
        const cb = a.job.coinbase(c.ex1[0..c.server.config.stratum.extranonce1_size], en2[0..en2_len], &cb_buffer);
        const root = btc.merkle(cb, a.job.txs.branch);
        const h = btc.header(rolling.assemble(a.job.version, a.mask, version_bits), a.job.prev, root, time, a.job.bits, nonce);
        const hash = btc.hash(&h);
        const is_block = btc.meets(hash, a.job.target);
        const accepted = btc.meets(hash, a.target);
        if (!accepted and !is_block) return c.reject(id, 23, "Low difficulty share");
        c.mutex.lock();
        if (c.seen.contains(hash)) {
            c.mutex.unlock();
            return c.reject(id, 22, "Duplicate share");
        }
        if (c.seen.count() >= c.server.config.runtime.max_share_keys and !is_block) {
            c.mutex.unlock();
            return error.ShareHistoryFull;
        }
        c.seen.put(hash, .{ .prev = a.job.prev }) catch |err| {
            c.mutex.unlock();
            return err;
        };
        c.mutex.unlock();
        if (is_block) {
            const block = try a.job.block(h, cb);
            c.server.submit.enqueue(block, a.job.height, c.name.text()) catch |err| {
                rt.alloc.free(block);
                c.mutex.lock();
                _ = c.seen.remove(hash);
                c.mutex.unlock();
                return err;
            };
        }
        // A consensus-valid block remains valid when the local share target is harder.
        if (!accepted and !is_block) return c.reject(id, 23, "Low difficulty share; block submitted");
        const actual = btc.difficulty(hash);
        const elapsed: u64 = @intCast(@max(0, std.Io.Timestamp.now(rt.io, .awake).nanoseconds - started));
        c.server.stats.share(c.id, a.diff, actual, hash, is_block, elapsed);
        c.mutex.lock();
        c.vardiff.share(a.diff);
        c.mutex.unlock();
        try c.reply(id, true);
    }
};
