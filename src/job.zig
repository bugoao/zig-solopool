const std = @import("std");
const btc = @import("bitcoin.zig");
const addr = @import("address.zig");
const rt = @import("runtime.zig");
const Config = @import("config.zig").Config;
pub const TxSet = struct {
    refs: std.atomic.Value(u32) = .init(1),
    a: std.mem.Allocator,
    raw: []u8,
    transaction_count: usize,
    branch: []btc.Hash,
    witness_root: btc.Hash,
    weight: usize,
    sigops: u64,
    has_witness: bool,
    fingerprint: btc.Hash,
    pub fn retain(t: *TxSet) *TxSet {
        _ = t.refs.fetchAdd(1, .monotonic);
        return t;
    }
    pub fn release(t: *TxSet) void {
        if (t.refs.fetchSub(1, .acq_rel) == 1) {
            const a = t.a;
            a.free(t.raw);
            a.free(t.branch);
            a.destroy(t);
        }
    }
    pub fn fromJson(a: std.mem.Allocator, value: std.json.Value, reuse: ?*TxSet) !*TxSet {
        if (value != .array or value.array.items.len > 100000) return error.InvalidTransactions;
        const transactions = value.array.items;
        var sha = std.crypto.hash.sha2.Sha256.init(.{});
        var total: usize = 0;
        var sigops: u64 = 0;
        var count: [8]u8 = undefined;
        std.mem.writeInt(u64, &count, transactions.len, .little);
        sha.update(&count);
        for (transactions) |tx| {
            const data = rt.str(rt.get(tx, "data"));
            const txid = rt.str(rt.get(tx, "txid"));
            const wtxid = rt.str(rt.get(tx, "hash"));
            if (data.len == 0 or data.len % 2 != 0 or txid.len != 64 or wtxid.len != 64) return error.InvalidTransactions;
            total += data.len / 2;
            if (total > 4000000) return error.BlockTooLarge;
            const cost = try metadata(rt.get(tx, "sigops"), 0, 80000);
            sigops += cost;
            if (sigops > 80000) return error.BlockSigopsExceeded;
            var lengths: [24]u8 = undefined;
            std.mem.writeInt(u64, lengths[0..8], data.len / 2, .little);
            const declared_weight = rt.get(tx, "weight");
            const weight_value = try metadata(declared_weight, 0, 4000000);
            if (declared_weight != .null and weight_value == 0) return error.TransactionWeightMismatch;
            std.mem.writeInt(u64, lengths[8..16], weight_value, .little);
            std.mem.writeInt(u64, lengths[16..24], cost, .little);
            sha.update(&lengths);
            sha.update(txid);
            sha.update(wtxid);
            sha.update(data);
        }
        var fp: btc.Hash = undefined;
        sha.final(&fp);
        if (reuse) |old| {
            if (old.raw.len == total and std.mem.eql(u8, &old.fingerprint, &fp)) return old.retain();
        }
        const t = try a.create(TxSet);
        errdefer a.destroy(t);
        const raw = try a.alloc(u8, total);
        errdefer a.free(raw);
        const txids = try a.alloc(btc.Hash, transactions.len);
        defer a.free(txids);
        const witness_nodes = try a.alloc(btc.Hash, transactions.len + 2);
        defer a.free(witness_nodes);
        witness_nodes[0] = @splat(0);
        var offset: usize = 0;
        var weight: usize = 0;
        var witness = false;
        var unique = std.AutoHashMap(btc.Hash, void).init(a);
        defer unique.deinit();
        for (transactions, 0..) |tx, i| {
            const data = rt.str(rt.get(tx, "data"));
            const bytes = raw[offset..][0 .. data.len / 2];
            try btc.unhex(bytes, data);
            offset += bytes.len;
            const info = try btc.transaction(bytes);
            const declared_weight = rt.get(tx, "weight");
            if (declared_weight != .null and try metadata(declared_weight, 0, 4000000) != info.weight) return error.TransactionWeightMismatch;
            txids[i] = try btc.hashFromDisplay(rt.str(rt.get(tx, "txid")));
            if (!std.mem.eql(u8, &txids[i], &info.txid)) return error.TransactionIdMismatch;
            const wtxid = try btc.hashFromDisplay(rt.str(rt.get(tx, "hash")));
            if (!std.mem.eql(u8, &wtxid, &info.wtxid)) return error.WitnessIdMismatch;
            witness_nodes[i + 1] = wtxid;
            const found = try unique.getOrPut(info.txid);
            if (found.found_existing) return error.DuplicateTransaction;
            weight += info.weight;
            witness = witness or info.witness;
        }
        const branch = try btc.branches(a, txids);
        errdefer a.free(branch);
        var node_count = transactions.len + 1;
        while (node_count > 1) {
            if (node_count % 2 == 1) witness_nodes[node_count] = witness_nodes[node_count - 1];
            var i: usize = 0;
            while (i < node_count) : (i += 2) {
                var pair: [64]u8 = undefined;
                @memcpy(pair[0..32], &witness_nodes[i]);
                @memcpy(pair[32..64], &witness_nodes[i + 1]);
                witness_nodes[i / 2] = btc.hash(&pair);
            }
            node_count = (node_count + 1) / 2;
        }
        t.* = .{ .a = a, .raw = raw, .transaction_count = transactions.len, .branch = branch, .witness_root = witness_nodes[0], .weight = weight, .sigops = sigops, .has_witness = witness, .fingerprint = fp };
        return t;
    }
};
pub const Job = struct {
    refs: std.atomic.Value(u32) = .init(1),
    arena: std.heap.ArenaAllocator,
    txs: *TxSet,
    id: u64,
    id_text: []const u8,
    height: u32,
    version: u32,
    required: u32,
    bits: u32,
    time: u32,
    min_time: u32,
    prev: btc.Hash,
    target: u256,
    value: u64,
    cb1: []const u8,
    work_offset: usize,
    publication: u64 = 0,
    template_clean: bool = false,
    cb2: []const u8,
    notify_clean: []const u8,
    notify_continue: []const u8,
    created_ms: i64,
    source: []const u8,
    peer: []const u8,
    fast: bool = false,
    submit_old: bool = true,
    fingerprint: btc.Hash,
    witness: bool = false,
    parent: ?*Job = null,
    pub fn retain(j: *Job) *Job {
        _ = j.refs.fetchAdd(1, .monotonic);
        return j;
    }
    pub fn release(j: *Job) void {
        if (j.refs.fetchSub(1, .acq_rel) == 1) {
            j.txs.release();
            if (j.parent) |parent| parent.release();
            j.arena.deinit();
            rt.alloc.destroy(j);
        }
    }
    pub fn fromGbt(c: *const Config, value: std.json.Value, id: u64, reuse: ?*TxSet, source: []const u8) !*Job {
        const height = try uint32(rt.get(value, "height"));
        if (height == 0 or height > 0x7fffffff) return error.InvalidHeight;
        const bits = try btc.parse32(rt.str(rt.get(value, "bits")));
        const target = try btc.target(bits);
        const limit = if (try c.chain() == .regtest) (@as(u256, 1) << 255) - 1 else (@as(u256, 1) << 224) - 1;
        if (target > limit) return error.TargetAbovePowLimit;
        var declared: btc.Hash = undefined;
        try btc.unhex(&declared, rt.str(rt.get(value, "target")));
        if (std.mem.readInt(u256, &declared, .big) != target) return error.TargetMismatch;
        const prev = try btc.hashFromDisplay(rt.str(rt.get(value, "previousblockhash")));
        const version_value = rt.get(value, "version");
        if (version_value != .integer or version_value.integer < -2147483648 or version_value.integer > 2147483647) return error.InvalidVersion;
        const version: u32 = @bitCast(@as(i32, @intCast(version_value.integer)));
        const required = try optional32(rt.get(value, "vbrequired"), 0);
        if (version & required != required) return error.MissingRequiredVersion;
        const time = try uint32(rt.get(value, "curtime"));
        const min_time = try optional32(rt.get(value, "mintime"), time);
        if (time < min_time or time > @as(u64, @intCast(@divFloor(rt.now(), 1000))) + 7200) return error.InvalidTime;
        const reward = rt.int(rt.get(value, "coinbasevalue"), -1);
        if (reward < 0 or reward > 2100000000000000) return error.InvalidCoinbaseValue;
        const txs = try TxSet.fromJson(rt.alloc, rt.get(value, "transactions"), reuse);
        errdefer txs.release();
        const weight_limit = try metadata(rt.get(value, "weightlimit"), 4000000, 4000000);
        const sigops_limit = try metadata(rt.get(value, "sigoplimit"), 80000, 80000);
        const j = try create(c, id, height, version, required, bits, time, min_time, prev, @intCast(reward), txs, rt.str(rt.get(rt.get(value, "coinbaseaux"), "flags")), rt.str(rt.get(value, "default_witness_commitment")), source, "", weight_limit, sigops_limit);
        j.submit_old = rt.boolean(rt.get(value, "submitold"), true);
        return j;
    }
    pub fn empty(c: *const Config, id: u64, height: u32, version: u32, bits: u32, time: u32, min_time: u32, prev: btc.Hash, peer: []const u8) !*Job {
        const array = std.json.Value{ .array = std.array_list.Managed(std.json.Value).init(rt.alloc) };
        const txs = try TxSet.fromJson(rt.alloc, array, null);
        errdefer txs.release();
        const halvings = height / @as(u32, if (try c.chain() == .regtest) 150 else 210000);
        const value: u64 = if (halvings >= 64) 0 else @as(u64, 5000000000) >> @as(u6, @intCast(halvings));
        const j = try create(c, id, height, version, 0, bits, time, min_time, prev, value, txs, "", "", "p2p_fast", peer, 4000000, 80000);
        j.fast = true;
        return j;
    }
    fn create(c: *const Config, id: u64, height: u32, version: u32, required: u32, bits: u32, time: u32, min_time: u32, prev: btc.Hash, value: u64, txs: *TxSet, flags_hex: []const u8, commit_hex: []const u8, source: []const u8, peer: []const u8, weight_limit: u64, sigops_limit: u64) !*Job {
        const j = try rt.alloc.create(Job);
        errdefer rt.alloc.destroy(j);
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        errdefer arena.deinit();
        const a = arena.allocator();
        const flags = try btc.decode(a, flags_hex);
        const commit = if (c.coinbase.segwit_commitment) try btc.decode(a, commit_hex) else "";
        if (commit.len > 0 and (commit.len < 38 or !std.mem.eql(u8, commit[0..6], &.{ 0x6a, 0x24, 0xaa, 0x21, 0xa9, 0xed }))) return error.InvalidWitnessCommitment;
        if (txs.has_witness and commit.len == 0) return error.MissingWitnessCommitment;
        if (commit.len > 0) {
            var witness_pair: [64]u8 = @splat(0);
            @memcpy(witness_pair[0..32], &txs.witness_root);
            const expected = btc.hash(&witness_pair);
            if (!std.mem.eql(u8, &expected, commit[6..38])) return error.WitnessCommitmentMismatch;
        }
        const payout = try addr.decode(c.coinbase.address, try c.chain());
        const coinbase_sigops: u64 = if (payout.len == 25 and payout.data[0] == 0x76) 4 else 0;
        if (txs.sigops + coinbase_sigops > sigops_limit) return error.BlockSigopsExceeded;
        const en_len = c.stratum.extranonce1_size + c.stratum.extranonce2_size;
        var script_buffer: [100]u8 = undefined;
        const h_len = btc.heightScript(&script_buffer, height);
        var message = c.coinbase.message;
        if (h_len + 9 + flags.len + message.len + en_len > 100) message = "";
        if (h_len + 9 + flags.len + message.len + en_len > 100) return error.CoinbaseScriptTooLarge;
        const suffix = try a.alloc(u8, 4 + 1 + 8 + 1 + payout.len + (if (commit.len > 0) @as(usize, 8 + 1) + commit.len else 0) + 4);
        @memset(suffix, 0);
        std.mem.writeInt(u32, suffix[0..4], 0xffffffff, .little);
        suffix[4] = if (commit.len > 0) 2 else 1;
        std.mem.writeInt(u64, suffix[5..13], value, .little);
        suffix[13] = payout.len;
        @memcpy(suffix[14..][0..payout.len], payout.bytes());
        if (commit.len > 0) {
            const p = 14 + @as(usize, payout.len);
            if (commit.len > 252) return error.WitnessScriptTooLarge;
            suffix[p + 8] = @intCast(commit.len);
            @memcpy(suffix[p + 9 ..][0..commit.len], commit);
        }
        var count_bytes: [9]u8 = undefined;
        const overhead = 80 * 4 + btc.putVar(&count_bytes, txs.transaction_count + 1) * 4;
        var prefix: []u8 = undefined;
        while (true) {
            const script_len = h_len + 9 + flags.len + message.len + en_len;
            prefix = try a.alloc(u8, 42 + h_len + 9 + flags.len + message.len);
            @memset(prefix, 0);
            std.mem.writeInt(u32, prefix[0..4], 2, .little);
            prefix[4] = 1;
            std.mem.writeInt(u32, prefix[37..41], 0xffffffff, .little);
            prefix[41] = @intCast(script_len);
            @memcpy(prefix[42..][0..h_len], script_buffer[0..h_len]);
            prefix[42 + h_len] = 8;
            @memcpy(prefix[42 + h_len + 9 ..][0..flags.len], flags);
            @memcpy(prefix[42 + h_len + 9 + flags.len ..], message);
            if (prefix.len + suffix.len + en_len > 512) return error.CoinbaseTooLarge;
            if (overhead + (prefix.len + suffix.len + en_len) * 4 + (if (commit.len > 0) @as(usize, 36) else 0) + txs.weight <= weight_limit) break;
            if (message.len == 0) return error.BlockWeightExceeded;
            message = "";
        }
        const id_text = try std.fmt.allocPrint(a, "{x}", .{id});
        var notify_prev: [32]u8 = undefined;
        for (0..8) |i| {
            const p = i * 4;
            for (0..4) |k| notify_prev[i * 4 + k] = prev[p + 3 - k];
        }
        const prev_hex = try btc.hex(a, &notify_prev);
        const cb1_hex = try btc.hex(a, prefix);
        const cb2_hex = try btc.hex(a, suffix);
        const branch_hex = try a.alloc([]const u8, txs.branch.len);
        for (txs.branch, 0..) |h, i| branch_hex[i] = try btc.hex(a, &h);
        const branch_json = try rt.json(a, branch_hex);
        const version_hex = try std.fmt.allocPrint(a, "{x:0>8}", .{version});
        const bits_hex = try std.fmt.allocPrint(a, "{x:0>8}", .{bits});
        const time_hex = try std.fmt.allocPrint(a, "{x:0>8}", .{time});
        const base = try std.fmt.allocPrint(a, "{{\"id\":null,\"method\":\"mining.notify\",\"params\":[\"{s}\",\"{s}\",\"{s}\",\"{s}\",{s},\"{s}\",\"{s}\",\"{s}\",", .{ id_text, prev_hex, cb1_hex, cb2_hex, branch_json, version_hex, bits_hex, time_hex });
        const clean = try std.fmt.allocPrint(a, "{s}true]}}\n", .{base});
        const continuing = try std.fmt.allocPrint(a, "{s}false]}}\n", .{base});
        var sha = std.crypto.hash.sha2.Sha256.init(.{});
        sha.update(&prev);
        sha.update(prefix);
        sha.update(suffix);
        sha.update(&txs.fingerprint);
        var job_fields: [20]u8 = undefined;
        std.mem.writeInt(u32, job_fields[0..4], version, .little);
        std.mem.writeInt(u32, job_fields[4..8], required, .little);
        std.mem.writeInt(u32, job_fields[8..12], bits, .little);
        std.mem.writeInt(u32, job_fields[12..16], time, .little);
        std.mem.writeInt(u32, job_fields[16..20], min_time, .little);
        sha.update(&job_fields);
        var fingerprint: btc.Hash = undefined;
        sha.final(&fingerprint);
        const source_copy = try a.dupe(u8, source);
        const peer_copy = try a.dupe(u8, peer);
        const network_target = try btc.target(bits);
        j.* = .{ .arena = arena, .txs = txs, .id = id, .id_text = id_text, .height = height, .version = version, .required = required, .bits = bits, .time = time, .min_time = min_time, .prev = prev, .target = network_target, .value = value, .cb1 = prefix, .work_offset = 42 + h_len + 1, .cb2 = suffix, .notify_clean = clean, .notify_continue = continuing, .created_ms = rt.mono(), .source = source_copy, .peer = peer_copy, .fingerprint = fingerprint, .witness = commit.len > 0 };
        return j;
    }
    /// Only before publication: no reader may hold this candidate yet.
    pub fn bindId(j: *Job, id: u64) !void {
        const a = j.arena.allocator();
        const previous = try std.fmt.allocPrint(a, "\"params\":[\"{s}\"", .{j.id_text});
        const next = try std.fmt.allocPrint(a, "\"params\":[\"{x}\"", .{id});
        const clean = try std.mem.replaceOwned(u8, a, j.notify_clean, previous, next);
        const continuing = try std.mem.replaceOwned(u8, a, j.notify_continue, previous, next);
        const text = try std.fmt.allocPrint(a, "{x}", .{id});
        j.id = id;
        j.id_text = text;
        j.notify_clean = clean;
        j.notify_continue = continuing;
    }
    pub fn writeNotify(j: *const Job, out: *rt.List(u8), id: u64, generation: u64, clean: bool) !void {
        const line = if (clean) j.notify_clean else j.notify_continue;
        const head = "{\"id\":null,\"method\":\"mining.notify\",\"params\":[\"";
        const marker = head.len + j.id_text.len + 3 + 64 + 3 + j.work_offset * 2;
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, generation, .little);
        try out.print("{s}{x}{s}{x}{s}", .{ line[0..head.len], id, line[head.len + j.id_text.len .. marker], &bytes, line[marker + 16 ..] });
    }
    pub fn reissue(old: *Job, id: u64) !*Job {
        const j = try rt.alloc.create(Job);
        errdefer rt.alloc.destroy(j);
        var arena = std.heap.ArenaAllocator.init(rt.alloc);
        errdefer arena.deinit();
        const a = arena.allocator();
        const previous = try std.fmt.allocPrint(a, "\"params\":[\"{s}\"", .{old.id_text});
        const next = try std.fmt.allocPrint(a, "\"params\":[\"{x}\"", .{id});
        const clean = try std.mem.replaceOwned(u8, a, old.notify_clean, previous, next);
        const continuing = try std.mem.replaceOwned(u8, a, old.notify_continue, previous, next);
        const id_text = try std.fmt.allocPrint(a, "{x}", .{id});
        j.* = old.*;
        j.refs = .init(1);
        j.arena = arena;
        j.id = id;
        j.id_text = id_text;
        j.notify_clean = clean;
        j.notify_continue = continuing;
        // Borrow payloads from their original owner, not a chain of reissues.
        j.parent = (old.parent orelse old).retain();
        j.txs = old.txs.retain();
        j.created_ms = rt.mono();
        j.source = "fast_timeout";
        j.peer = "";
        j.fast = false;
        return j;
    }
    pub fn coinbase(j: *const Job, ex1: []const u8, ex2: []const u8, buffer: []u8) []u8 {
        return j.coinbaseWork(ex1, ex2, 0, buffer);
    }
    pub fn coinbaseWork(j: *const Job, ex1: []const u8, ex2: []const u8, generation: u64, buffer: []u8) []u8 {
        const len = j.cb1.len + ex1.len + ex2.len + j.cb2.len;
        const out = buffer[0..len];
        var p: usize = 0;
        for ([_][]const u8{ j.cb1, ex1, ex2, j.cb2 }) |part| {
            @memcpy(out[p..][0..part.len], part);
            p += part.len;
        }
        std.mem.writeInt(u64, out[j.work_offset..][0..8], generation, .little);
        return out;
    }
    pub fn block(j: *const Job, h: [80]u8, cb: []const u8) ![]u8 {
        const out = try rt.alloc.alloc(u8, 80 + 9 + cb.len + (if (j.witness) @as(usize, 36) else 0) + j.txs.raw.len);
        errdefer rt.alloc.free(out);
        @memcpy(out[0..80], &h);
        var p: usize = 80;
        p += btc.putVar(out[p..], j.txs.transaction_count + 1);
        if (j.witness) {
            @memcpy(out[p..][0..4], cb[0..4]);
            p += 4;
            out[p] = 0;
            out[p + 1] = 1;
            p += 2;
            @memcpy(out[p..][0 .. cb.len - 8], cb[4 .. cb.len - 4]);
            p += cb.len - 8;
            out[p] = 1;
            out[p + 1] = 32;
            @memset(out[p + 2 ..][0..32], 0);
            p += 34;
            @memcpy(out[p..][0..4], cb[cb.len - 4 ..]);
            p += 4;
        } else {
            @memcpy(out[p..][0..cb.len], cb);
            p += cb.len;
        }
        @memcpy(out[p..][0..j.txs.raw.len], j.txs.raw);
        p += j.txs.raw.len;
        return rt.alloc.realloc(out, p);
    }
};
fn uint32(v: std.json.Value) !u32 {
    if (v != .integer or v.integer < 0 or v.integer > 0xffffffff) return error.InvalidInteger;
    return @intCast(v.integer);
}
fn optional32(v: std.json.Value, fallback: u32) !u32 {
    return if (v == .null) fallback else uint32(v);
}
fn metadata(v: std.json.Value, fallback: u64, maximum: u64) !u64 {
    if (v == .null) return fallback;
    if (v != .integer or v.integer < 0 or v.integer > maximum) return error.InvalidTemplateMetadata;
    return @intCast(v.integer);
}
