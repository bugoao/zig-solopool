"""Independent Stratum miner + real Bitcoin Core acceptance regression (stdlib only)."""
from __future__ import annotations

import argparse
import base64
import hashlib
import http.cookiejar
import json
import os
import re
from pathlib import Path
import secrets
import socket
import statistics
import struct
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
DIFF_ONE = 0xFFFF << 208


def sha256d(data):
    return hashlib.sha256(hashlib.sha256(data).digest()).digest()


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def until(operation, timeout=20, description="condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = operation()
            if value:
                return value
        except (OSError, ValueError, KeyError, RuntimeError) as error:
            last = error
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {description}: {last}")


class RPC:
    def __init__(self, port, user, password, wallet=None):
        self.url = f"http://127.0.0.1:{port}/"
        if wallet:
            self.url += f"wallet/{wallet}"
        self.auth = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    def __call__(self, method, *params):
        request = urllib.request.Request(
            self.url,
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
            {"Authorization": self.auth, "Content-Type": "application/json"},
        )
        try:
            longpoll = method == "getblocktemplate" and params and isinstance(params[0], dict) and params[0].get("longpollid")
            with urllib.request.urlopen(request, timeout=180 if longpoll else 15) as response:
                result = json.load(response)
        except urllib.error.HTTPError as error:
            result = json.load(error)
        if result.get("error"):
            raise RuntimeError(f"RPC {method}: {result['error']}")
        return result["result"]


class Miner:
    """Consumes only advertised Stratum bytes; no imports from pool code."""

    def __init__(self, port, name="independent.worker"):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.socket.settimeout(90)
        self.buffer = b""
        self.serial = 0
        self.messages = []
        self.jobs = []
        self.difficulty = None
        self.name = name
        self.ex1 = b""
        self.ex2_size = 0
        self.mask = 0
        self.rolling = False

    def close(self):
        self.socket.close()

    def send(self, method, params):
        self.serial += 1
        self.socket.sendall(json.dumps({"id": self.serial, "method": method, "params": params}).encode() + b"\n")
        return self.serial

    def read(self):
        while b"\n" not in self.buffer:
            data = self.socket.recv(65536)
            if not data:
                raise RuntimeError("Stratum connection closed")
            self.buffer += data
        line, self.buffer = self.buffer.split(b"\n", 1)
        result = json.loads(line)
        self.messages.append(result)
        if result.get("method") == "mining.notify":
            self.jobs.append(result["params"])
        if result.get("method") == "mining.set_difficulty":
            self.difficulty = result["params"][0]
        if result.get("method") == "mining.set_version_mask":
            self.mask = int(result["params"][0], 16)
        return result

    def response(self, serial):
        for message in self.messages:
            if message.get("id") == serial:
                return message
        while True:
            message = self.read()
            if message.get("id") == serial:
                return message

    def request(self, method, params):
        return self.response(self.send(method, params))

    def initialize(self, rolling=True, suggested_difficulty=None):
        self.rolling = rolling
        if rolling:
            configured = self.request("mining.configure", [["version-rolling"], {"version-rolling.mask": "1fffe000", "version-rolling.min-bit-count": 2}])
            assert configured["result"]["version-rolling"] is True, configured
            self.mask = int(configured["result"]["version-rolling.mask"], 16)
        subscribed = self.request("mining.subscribe", ["IndependentPython/1.0"])
        assert subscribed["error"] is None, subscribed
        self.ex1 = bytes.fromhex(subscribed["result"][1])
        self.ex2_size = subscribed["result"][2]
        if suggested_difficulty is not None:
            assert self.request("mining.suggest_difficulty", [suggested_difficulty])["result"] is True
        authorized = self.request("mining.authorize", [self.name, "x"])
        assert authorized["result"] is True, authorized
        return self.wait_job()

    def wait_job(self, previous_hash=None, minimum_branches=0, job_id=None):
        while True:
            for job in reversed(self.jobs):
                if len(job[4]) >= minimum_branches and (previous_hash is None or self.previous_hash(job) == previous_hash) and (job_id is None or int(job[0], 16) >= job_id):
                    return job
            self.read()

    @staticmethod
    def previous_hash(job):
        encoded = bytes.fromhex(job[1])
        little = b"".join(encoded[i:i + 4][::-1] for i in range(0, 32, 4))
        return little[::-1].hex()

    def solve(self, job, version_bits=0, extra_seed=0, want_block=True):
        extra = extra_seed.to_bytes(self.ex2_size, "little")
        coinbase = bytes.fromhex(job[2]) + self.ex1 + extra + bytes.fromhex(job[3])
        merkle = sha256d(coinbase)
        for branch in job[4]:
            merkle = sha256d(merkle + bytes.fromhex(branch))
        bits = int(job[6], 16)
        mantissa, exponent = bits & 0x7FFFFF, bits >> 24
        target = mantissa << (8 * (exponent - 3)) if exponent >= 3 else mantissa >> (8 * (3 - exponent))
        previous = bytes.fromhex(self.previous_hash(job))[::-1]
        version = (int(job[5], 16) & ~self.mask) | version_bits
        prefix = struct.pack("<I", version) + previous + merkle + struct.pack("<II", int(job[7], 16), bits)
        assert len(prefix) == 76
        for nonce in range(1_000_000):
            header = prefix + struct.pack("<I", nonce)
            digest = sha256d(header)
            if (int.from_bytes(digest, "little") <= target) == want_block:
                fields = [self.name, job[0], extra.hex(), job[7], f"{nonce:08x}", f"{version_bits:08x}"]
                if not self.rolling:
                    fields.pop()
                return fields, digest[::-1].hex(), coinbase, header
        raise AssertionError("Unable to find regtest solution")


def witness_commitment(block):
    leaves = [bytes(32)] + [bytes.fromhex(tx["hash"])[::-1] for tx in block["tx"][1:]]
    while len(leaves) > 1:
        if len(leaves) % 2:
            leaves.append(leaves[-1])
        leaves = [sha256d(leaves[i] + leaves[i + 1]) for i in range(0, len(leaves), 2)]
    return "6a24aa21a9ed" + sha256d(leaves[0] + bytes(32)).hex()


def run(args):
    from protocol_harness import RpcProxy, LocalPeer, witness_coinbase
    started = time.monotonic()
    run_id = time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(3)
    artifact_dir = ROOT / "artifacts" / ("regtest-" + run_id)
    core_data = artifact_dir / "bitcoin"
    core_data.mkdir(parents=True)
    rpc_port, p2p_port, stratum_port, api_port, zmq_port = [available_port() for _ in range(5)]
    user, password = "zigregtest", secrets.token_hex(24)
    evidence = {"status": "running", "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "bitcoind": str(args.bitcoind), "tests": []}
    core = pool = None
    proxy = fake_peer = None
    core_log = open(artifact_dir / "bitcoin-console.log", "wb")
    pool_log = open(artifact_dir / "pool.log", "wb")
    miners = []

    def checked(name, details=None):
        evidence["tests"].append({"name": name, "passed": True, "details": details})
        print("PASS", name, flush=True)

    try:
        version = subprocess.check_output([str(args.bitcoind), "--version"], text=True).splitlines()[0]
        evidence["bitcoin_version"] = version
        core = subprocess.Popen([
            str(args.bitcoind), "-regtest", "-server=1", f"-datadir={core_data}",
            f"-rpcuser={user}", f"-rpcpassword={password}", f"-rpcport={rpc_port}",
            "-rpcbind=127.0.0.1", "-rpcallowip=127.0.0.1", f"-port={p2p_port}",
            "-bind=127.0.0.1", "-dnsseed=0", "-fixedseeds=0", "-discover=0", "-listenonion=0",
            "-connect=0", "-fallbackfee=0.0002", "-txindex=1", "-printtoconsole=1",
            f"-zmqpubhashblock=tcp://127.0.0.1:{zmq_port}",
        ], stdout=core_log, stderr=subprocess.STDOUT)
        rpc = RPC(rpc_port, user, password)
        until(lambda: rpc("getblockchaininfo"), description="Bitcoin Core RPC")
        proxy = RpcProxy(rpc)
        rpc("createwallet", "regression")
        wallet = RPC(rpc_port, user, password, "regression")
        payout = wallet("getnewaddress", "fixed-payout", "bech32")
        rpc("generatetoaddress", 101, payout)
        checked("real_bitcoin_core_started", {"version": version, "height": rpc("getblockcount")})
        config = {
            "network": "regtest", "log_level": "debug",
            "bitcoind": {"rpc_url": f"http://127.0.0.1:{proxy.port}", "rpc_user": user, "rpc_password": password,
                         "rpc_timeout_ms": 3000,
                         "failure_grace_ms": 500,
                         "p2p_fast_job_timeout_ms": 1000, "zmq_block_urls": [f"tcp://127.0.0.1:{zmq_port}"]},
            "stratum": {"listen_port": stratum_port, "extranonce1_size": 4, "extranonce2_size": 8, "idle_timeout_secs": 180,
                        "max_connections": 1,
                        "public_url": "stratum+tcp://private-pool.example.invalid:3333"},
            "coinbase": {"address": payout, "message": "ZigSolo-regression", "segwit_commitment": True},
            "difficulty": {"min": 1e-12, "max": 1e12, "default": 1e-12, "retarget_time_secs": 2},
            "runtime": {"data_dir": str(artifact_dir / "pool-data"), "stats_interval_secs": 1},
            "api": {"enabled": True, "listen_port": api_port, "p2p_fast_peer_uuid": "11111111-1111-4111-8111-111111111111"},
            "p2p": {"enabled": True, "auto_enabled": False},
        }
        config_file = artifact_dir / "config.local.json"
        config["bitcoind"]["p2p_fast_peer"] = f"127.0.0.1:{p2p_port}"
        config_file.write_text(json.dumps(config, indent=2), encoding="utf-8")
        pool = subprocess.Popen([str(args.pool), "--config", str(config_file), "--run-for", "110"], cwd=ROOT, stdout=pool_log, stderr=subprocess.STDOUT)

        def connect_miner():
            if pool.poll() is not None:
                raise AssertionError(f"Pool exited {pool.returncode}; see {artifact_dir / 'pool.log'}")
            return Miner(stratum_port, payout + ".privacy-worker")

        miner = until(connect_miner, description="Zig Stratum listening")
        miners.append(miner)
        job = miner.initialize()
        # Legacy max_connections is accepted but must not restrict live connections.
        extra = Miner(stratum_port, "legacy-limit-ignored.worker")
        miners.append(extra)
        extra.initialize()
        assert extra.ex1 != miner.ex1
        extra.close()
        miners.remove(extra)
        checked("legacy_connection_limit_does_not_restrict_stratum")
        base = f"http://127.0.0.1:{api_port}"
        def public(path):
            with urllib.request.urlopen(base + path, timeout=10) as response:
                return json.load(response)
        assert public("/readyz")["ready"] is True
        public_config = public("/api/config")
        assert "payoutAddress" not in public_config
        assert "stratumPort" not in public_config and "stratumPublicUrl" not in public_config
        assert "private-pool.example.invalid" not in json.dumps(public_config)
        assert public_config["managementPath"] == "/p2p-fast-peers"
        public_stats = public("/api/stats")
        assert "payoutAddress" not in public_stats
        with urllib.request.urlopen(base, timeout=10) as response:
            dashboard_html = response.read().decode()
            assert "Zig SoloPool" in dashboard_html
            assert "Stratum 端点" not in dashboard_html and 'id="endpoint"' not in dashboard_html
            assert "P2P 新区块动态" in dashboard_html and 'id="management-link"' in dashboard_html
        activity = public("/api/p2p/activity")
        assert all(event["peer"] is None for event in activity["events"])
        checked("dashboard_privacy_and_p2p_activity_entry")
        try:
            urllib.request.urlopen(base + "/api/p2p-fast/peers", timeout=10)
            raise AssertionError("Unauthenticated management API access accepted")
        except urllib.error.HTTPError as error:
            assert error.code == 401
        try:
            urllib.request.urlopen(base + "/11111111-1111-4111-8111-111111111111", timeout=10)
            raise AssertionError("Legacy UUID management entry accepted")
        except urllib.error.HTTPError as error:
            assert error.code == 404
        browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        with browser.open(base + "/p2p-fast-peers", timeout=10) as response:
            login_html = response.read().decode()
            assert 'id="uuid"' in login_html
            assert 'const token = ""' in login_html
        auth_request = urllib.request.Request(
            base + "/api/p2p-fast/authenticate",
            data=json.dumps({"uuid": "11111111-1111-4111-8111-111111111111"}).encode(),
            headers={"Content-Type": "application/json", "Origin": base},
            method="POST",
        )
        with browser.open(auth_request, timeout=10) as response:
            authentication = json.load(response)
            assert authentication["authenticated"] is True
            csrf = authentication["csrfToken"]
        with browser.open(base + "/p2p-fast-peers", timeout=10) as response:
            admin_html = response.read().decode()
            assert 'const token = "' + csrf + '"' in admin_html
        def manage(path, method="GET", payload=None, with_csrf=True):
            headers = {"Content-Type": "application/json", "Origin": base}
            if with_csrf:
                headers["X-P2P-CSRF-Token"] = csrf
            req = urllib.request.Request(base + "/api/p2p-fast/" + path, data=None if payload is None else json.dumps(payload).encode(), headers=headers, method=method)
            with browser.open(req, timeout=15) as response:
                return json.load(response)
        try:
            manage("auto/blacklist", "DELETE", with_csrf=False)
            raise AssertionError("Missing CSRF token accepted")
        except urllib.error.HTTPError as error:
            assert error.code == 403
        checked("management_page_authentication_and_csrf")
        peer_rows = until(lambda: [p for p in manage("peers") if p["state"] == "ready"], description="real Core P2P handshake")
        until(lambda: "ZMQ connected" in (artifact_dir / "pool.log").read_text(), description="real Core ZMQ handshake")
        assert any("ZigSolo" in p.get("subver", "") for p in rpc("getpeerinfo"))
        checked("real_bitcoin_core_p2p_handshake", {"peer": peer_rows[0]["peer"], "state": peer_rows[0]["state"]})
        assert Miner.previous_hash(job) == rpc("getbestblockhash"), job
        checked("stratum_subscribe_authorize_bip310", {"extranonce1": miner.ex1.hex(), "extranonce2_size": miner.ex2_size, "job": job[0]})
        retarget = Miner(stratum_port, "retarget.worker")
        miners.append(retarget)
        initial_job = retarget.initialize()
        initial_count = proxy.regular_gbt_calls
        old_share, old_hash, _, _ = retarget.solve(initial_job, extra_seed=30, want_block=False)
        assert retarget.request("mining.suggest_difficulty", [1e12])["result"] is True
        harder_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(initial_job[0], 16) + 1)
        assert retarget.difficulty == 1e12
        assert retarget.request("mining.submit", old_share)["result"] is True
        low_share, _, _, _ = retarget.solve(harder_job, extra_seed=31, want_block=False)
        assert retarget.request("mining.submit", low_share)["error"][0] == 23
        silent_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(harder_job[0], 16) + 1)
        assert 0 < retarget.difficulty < 1e12
        first_silent_difficulty = retarget.difficulty
        zero_share_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(silent_job[0], 16) + 1)
        assert retarget.difficulty == first_silent_difficulty * 0.5
        assert retarget.request("mining.suggest_difficulty", [1e-12])["result"] is True
        easier_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(zero_share_job[0], 16) + 1)
        assert retarget.difficulty == 1e-12
        duplicate_share, duplicate_hash, _, _ = retarget.solve(easier_job, extra_seed=30, want_block=False)
        assert duplicate_hash == old_hash
        assert retarget.request("mining.submit", duplicate_share)["error"][0] == 22
        weighted = [s for s in public("/api/shares") if s["extranonce1"] == retarget.ex1.hex() and s["hash"] == old_hash]
        assert weighted[0]["assignedDifficulty"] == 1e-12
        assert proxy.regular_gbt_calls == initial_count
        retarget.close()
        miners.remove(retarget)
        checked("vardiff_silent_retarget_old_target_weight_and_hash_dedup_without_gbt")
        job = miner.wait_job(previous_hash=rpc("getbestblockhash"), job_id=public("/api/stats")["job"]["jobId"])
        fields, found_hash, coinbase, header = miner.solve(job, version_bits=0x2000)
        for index, value, code in [(2, "00", 20), (3, "gggggggg", 20), (3, "00000000", 20), (3, f"{int(time.time()) + 7300:08x}", 20), (4, "0000000", 20), (5, "80000000", 20), (0, "foreign.worker", 24), (1, "ffffffffffffffff", 21)]:
            invalid = list(fields)
            invalid[index] = value
            result = miner.request("mining.submit", invalid)
            assert result["error"][0] == code, (index, value, result)
        unauthenticated = Miner(stratum_port, "unauthorized.worker")
        miners.append(unauthenticated)
        assert unauthenticated.request("mining.submit", fields)["error"][0] == 25
        unauthenticated.request("mining.subscribe", [])
        assert unauthenticated.request("mining.submit", fields)["error"][0] == 24
        unauthenticated.close()
        miners.remove(unauthenticated)
        checked("stratum_ntime_hex_lengths_version_mask_worker_and_authorization_matrix")

        durations = []
        for seed in range(args.benchmark_shares):
            sample, _, _, _ = miner.solve(job, extra_seed=100 + seed, want_block=False)
            start = time.perf_counter()
            result = miner.request("mining.submit", sample)
            durations.append((time.perf_counter() - start) * 1000)
            assert result["result"] is True, result
        if durations:
            evidence["share_latency_sample"] = {"shares": len(durations), "p50_ms": round(statistics.median(durations), 4), "p95_ms": round(sorted(durations)[int((len(durations) - 1) * 0.95)], 4), "scope": "one independent client, loopback Stratum request/response; mining work excluded"}
            checked("independent_non_block_share_latency_sample", evidence["share_latency_sample"])
        response = miner.request("mining.submit", fields)
        assert response["result"] is True, response
        until(lambda: rpc("getbestblockhash") == found_hash, description="Core acceptance of Stratum solution")
        block = rpc("getblock", found_hash, 2)
        assert block["height"] == 102
        assert block["tx"][0]["vout"][0]["scriptPubKey"]["address"] == payout
        assert block["tx"][0]["vout"][0]["value"] == 50.0
        assert block["tx"][0]["vin"][0]["txinwitness"] == ["00" * 32]
        commitment = witness_commitment(block)
        assert block["tx"][0]["vout"][-1]["scriptPubKey"]["hex"] == commitment
        checked("stratum_empty_block_accepted_fixed_payout_and_witness", {"hash": found_hash, "height": block["height"], "payout": payout, "commitment": commitment, "version": block["versionHex"]})

        def assert_public_identity(value):
            if isinstance(value, dict):
                assert not {"name", "worker", "sessionId", "peer", "ip"}.intersection(value), value
                for item in value.values():
                    assert_public_identity(item)
            elif isinstance(value, list):
                for item in value:
                    assert_public_identity(item)
            elif isinstance(value, str):
                assert payout not in value and miner.name not in value, value

        for path in ("/api/workers", "/api/workers?all=1", "/api/shares", "/api/blocks", "/api/info", "/api/pool",
                     "/api/client/" + payout, "/api/client/" + payout + "/" + miner.name):
            assert_public_identity(public(path))
        for path in ("/api/workers", "/api/shares", "/api/blocks"):
            rows = public(path)
            matching = [row for row in rows if row["extranonce1"] == miner.ex1.hex()]
            assert matching and all(row["userAgent"] == "IndependentPython/1.0" for row in matching), rows
        checked("public_miner_identity_is_ua_and_en1_without_btc_address_or_session")

        duplicate = miner.request("mining.submit", fields)
        assert duplicate["error"][0] == 22, duplicate
        checked("duplicate_share_rejected")
        malformed = list(fields)
        malformed[2] = "xx"
        result = miner.request("mining.submit", malformed)
        assert result["error"][0] == 20, result
        checked("malformed_extranonce_rejected")

        second = Miner(stratum_port, "different.worker")
        miners.append(second)
        second.initialize()
        assert second.ex1 != miner.ex1
        foreign = list(fields)
        foreign[0] = second.name
        result = second.request("mining.submit", foreign)
        assert result["error"][0] == 21, result
        checked("connection_assignment_and_extranonce_isolation")

        txids = []
        for amount in [1.25, 2.5, 3.75]:
            destination = wallet("getnewaddress", "mempool", "bech32")
            txids.append(wallet("sendtoaddress", destination, amount))
        assert len(rpc("getrawmempool")) >= 3
        current_tip = rpc("getbestblockhash")
        job = miner.wait_job(previous_hash=current_tip, minimum_branches=2)
        fields, found_hash, _, _ = miner.solve(job, version_bits=0x4000, extra_seed=2)
        response = miner.request("mining.submit", fields)
        assert response["result"] is True, response
        until(lambda: rpc("getbestblockhash") == found_hash, description="Core acceptance of transaction block")
        block = rpc("getblock", found_hash, 2)
        assert set(txids).issubset({tx["txid"] for tx in block["tx"]})
        assert any(tx["txid"] != tx["hash"] for tx in block["tx"][1:])
        assert block["tx"][0]["vout"][0]["scriptPubKey"]["address"] == payout
        assert block["tx"][0]["vout"][0]["value"] > 50
        commitment = witness_commitment(block)
        assert block["tx"][0]["vout"][-1]["scriptPubKey"]["hex"] == commitment
        checked("stratum_multi_transaction_segwit_block_and_fees", {"hash": found_hash, "height": block["height"], "transactions": len(block["tx"]), "payout": payout, "value": block["tx"][0]["vout"][0]["value"], "commitment": commitment})
        announced_hash = rpc("generatetoaddress", 1, payout)[0]
        events = until(lambda: [e for e in public("/api/p2p/activity")["events"] if e["hash"] == announced_hash and e["confirmed"]], description="real P2P announcement and Core confirmation")
        event = events[0]
        assert event["peer"] is None and re.fullmatch(r"[0-9a-f]{12}", event["peerId"])
        assert event["height"] == rpc("getblockcount") and event["timestampMs"] > 0
        assert event["peerId"] == peer_rows[0]["peerId"]
        private_events = manage("activity")
        assert any(e["hash"] == announced_hash and e["peer"] == f"127.0.0.1:{p2p_port}" for e in private_events)
        assert "127.0.0.1" not in json.dumps(public("/api/p2p/activity"))
        checked("real_p2p_new_block_activity_redacts_loopback_endpoint", {"hash": announced_hash, "peerId": event["peerId"], "height": event["height"]})
        notifications = until(lambda: public("/api/stats")["zmqNotifications"], description="real Core hashblock notification")
        checked("real_core_zmtp_hashblock_notification", {"notifications": notifications})
        fake_peer = LocalPeer()
        manage("peers", "POST", {"peer": fake_peer.endpoint})
        until(lambda: fake_peer.ready.is_set(), description="scripted peer handshake")
        tip = rpc("getbestblockhash")
        current = miner.wait_job(previous_hash=tip, job_id=public("/api/stats")["job"]["jobId"])
        assert len(current[4]) == 0
        _, invalid_hash, _, invalid_header = miner.solve(current, extra_seed=10, want_block=False)
        _, fast_hash, cb, fast_header = miner.solve(current, extra_seed=11)
        fake_peer.send("headers", b"\x01" + invalid_header + b"\x00")
        fake_peer.send("headers", b"\x01" + fast_header + b"\x00")
        until(lambda: public("/api/stats")["job"]["fast"], description="P2P fast job")
        fast_events = [e for e in public("/api/p2p/activity")["events"] if e["hash"] == fast_hash]
        assert len(fast_events) == 1 and fast_events[0]["fast"] and not fast_events[0]["confirmed"]
        fake_peer.send("cmpctblock", fast_header + bytes(8) + b"\x00\x01\x00" + witness_coinbase(cb))
        def non_fast_job():
            snapshot = public("/api/stats")["job"]
            return snapshot if not snapshot["fast"] else None
        fallback = until(non_fast_job, description="fast timeout fallback")
        assert fallback["height"] == rpc("getblockcount") + 1
        events = public("/api/p2p/activity")["events"]
        assert invalid_hash not in [e["hash"] for e in events]
        assert len([e for e in events if e["hash"] == fast_hash]) == 1
        checked("p2p_headers_fast_job_dedup_invalid_pow_and_timeout", {"hash": fast_hash, "fallbackHeight": fallback["height"]})

        current = miner.wait_job(previous_hash=tip, job_id=public("/api/stats")["job"]["jobId"])
        _, takeover_hash, cb, takeover_header = miner.solve(current, extra_seed=12)
        compact = takeover_header + bytes(8) + b"\x00\x01\x00" + witness_coinbase(cb)
        fake_peer.send("cmpctblock", compact)
        until(lambda: public("/api/stats")["job"]["fast"], description="compact block fast publication")
        submitted = rpc("submitblock", (takeover_header + b"\x01" + witness_coinbase(cb)).hex())
        assert submitted is None, submitted
        until(lambda: any(e["hash"] == takeover_hash and e["confirmed"] for e in public("/api/p2p/activity")["events"]), description="authoritative GBT takeover")
        until(lambda: not public("/api/stats")["job"]["fast"], description="GBT full job")
        checked("p2p_compact_block_and_authoritative_gbt_takeover", {"hash": takeover_hash})

        current = miner.wait_job(previous_hash=takeover_hash, job_id=public("/api/stats")["job"]["jobId"])
        _, malformed_hash, cb, malformed_header = miner.solve(current, extra_seed=13)
        fake_peer.send("cmpctblock", malformed_header + bytes(8) + b"\x00\x01\x00" + witness_coinbase(cb)[:-2])
        until(lambda: any(p["peer"] == fake_peer.endpoint and p["state"] == "failed" for p in manage("peers")), description="malformed compact block disconnect")
        assert malformed_hash not in [e["hash"] for e in public("/api/p2p/activity")["events"]]
        manage("peers?peer=" + fake_peer.endpoint, "DELETE")
        fake_peer.close()
        fake_peer = None
        checked("malformed_compact_block_rejected_before_fast_job")
        until(lambda: (miner.request("mining.submit", fields).get("error") or [None])[0] == 21, description="clean job late-share grace expiration")
        strict = Miner(stratum_port, "hard-target.worker")
        miners.append(strict)
        strict_job = strict.initialize(suggested_difficulty=1e12)
        assert strict.difficulty == 1e12
        low, _, _, _ = strict.solve(strict_job, extra_seed=20, want_block=False)
        assert strict.request("mining.submit", low)["error"][0] == 23
        solution, strict_hash, _, _ = strict.solve(strict_job, extra_seed=21)
        assert strict.request("mining.submit", solution)["result"] is True
        until(lambda: rpc("getbestblockhash") == strict_hash, description="network block below harder assigned share target")
        checked("stale_assignment_low_difficulty_and_network_block_with_harder_share_target")
        rpc("invalidateblock", strict_hash)
        rollback_tip = rpc("getbestblockhash")
        until(lambda: not public("/api/stats")["job"]["fast"] and public("/api/stats")["job"]["height"] == rpc("getblockcount") + 1, description="authoritative reorg rollback")
        miner.wait_job(previous_hash=rollback_tip, job_id=public("/api/stats")["job"]["jobId"])
        rpc("reconsiderblock", strict_hash)
        until(lambda: rpc("getbestblockhash") == strict_hash and not public("/api/stats")["job"]["fast"] and public("/api/stats")["job"]["height"] == rpc("getblockcount") + 1, description="reorg branch restored")
        current = miner.wait_job(previous_hash=strict_hash, job_id=public("/api/stats")["job"]["jobId"])
        checked("real_core_reorg_rollback_and_branch_restoration")

        silent_fields, _, _, _ = miner.solve(current, extra_seed=22, want_block=False)
        before_outage = public("/api/stats")["job"]["jobId"]
        proxy.reject_templates.set()
        proxy.disconnect_longpolls()
        until(lambda: not public("/api/stats")["ready"], description="RPC outage readiness")
        try:
            public("/readyz")
            raise AssertionError("Readiness remained successful during RPC outage")
        except urllib.error.HTTPError as error:
            assert error.code == 503
        until(lambda: (miner.request("mining.submit", silent_fields).get("error") or [None])[0] == 21, description="RPC grace expires old assignments")
        proxy.reject_templates.clear()
        until(lambda: public("/api/stats")["ready"] and public("/api/stats")["job"]["jobId"] != before_outage, description="RPC availability and fresh assignments restored")
        checked("rpc_failure_grace_stops_expired_work_and_recovers")
        # Management mutations must persist independently of configured peers.
        manual = f"127.0.0.1:{available_port()}"
        manage("peers", "POST", {"peer": manual})
        assert manual in manage("peers/export")
        assert manage("peers?peer=" + manual, "DELETE")["removed"] is True
        assert manual not in manage("peers/export")
        assert manage("auto")["blacklistedPeers"] >= 1
        manage("auto/blacklist", "DELETE")
        assert manage("auto")["blacklistedPeers"] == 0
        checked("peer_add_remove_export_blacklist_persistence")
        persistent_peer = f"127.0.0.1:{available_port()}"
        manage("peers", "POST", {"peer": persistent_peer})
        manage("auto", "PUT", {"enabled": False, "targetPeers": 17})
        proxy.reject_submissions.set()
        current = miner.wait_job(previous_hash=rpc("getbestblockhash"), job_id=public("/api/stats")["job"]["jobId"])
        pending_fields, pending_hash, _, _ = miner.solve(current, extra_seed=14)
        pending_response = miner.request("mining.submit", pending_fields)
        assert pending_response["result"] is True, pending_response
        pending_path = artifact_dir / "pool-data" / "pending-blocks" / (pending_hash + ".json")
        until(lambda: pending_path.exists(), description="submission outage persistence")
        assert rpc("getbestblockhash") != pending_hash
        checked("submit_outage_candidate_persisted", {"hash": pending_hash})
        until(lambda: bool(proxy.longpoll_connections), description="persistent longpoll connection")
        idle_gbt_count = proxy.regular_gbt_calls
        idle_start = time.monotonic()
        while time.monotonic() - idle_start < 5:
            assert public("/api/stats")["ready"]
            time.sleep(0.1)
        assert proxy.regular_gbt_calls == idle_gbt_count
        checked("idle_pool_has_no_periodic_gbt_requests", {"idle_seconds": 5, "additional_gbt_requests": 0})
        for m in miners:
            m.close()
        miners.clear()
        pool.wait(timeout=120)
        assert pool.returncode == 0, (artifact_dir / "pool.log").read_text(errors="replace")[-6000:]
        checked("graceful_shutdown")
        saved = json.loads((artifact_dir / "pool-data" / "stats.json").read_text())
        assert saved["totals"]["blocks_accepted"] >= 2
        assert saved["totals"]["accepted"] >= 2
        checked("statistics_persisted", saved["totals"])
        # Recover both a committed JSON and its crash-left temporary companion.
        pending_path.with_suffix(".json.tmp").write_bytes(pending_path.read_bytes())
        proxy.reject_submissions.clear()
        pool = subprocess.Popen([str(args.pool), "--config", str(config_file), "--run-for", "8"], cwd=ROOT, stdout=pool_log, stderr=subprocess.STDOUT)
        until(lambda: public("/readyz")["ready"], description="restarted pool")
        until(lambda: rpc("getbestblockhash") == pending_hash and not pending_path.exists() and not pending_path.with_suffix(".json.tmp").exists(), description="pending block recovery and Core acceptance")
        restored = public("/api/stats")
        assert restored["totals"]["blocks_accepted"] == saved["totals"]["blocks_accepted"] + 1
        assert restored["totals"]["blocks_found"] == saved["totals"]["blocks_found"]
        assert restored["connections"] == 0 and public("/api/info/chart")
        assert public("/api/workers?all=1") and all(not w["active"] for w in public("/api/workers?all=1"))
        assert_public_identity(public("/api/info"))
        recovered_blocks = public("/api/blocks")
        assert_public_identity(recovered_blocks)
        recovered = next(row for row in recovered_blocks if row["hash"] == pending_hash)
        assert recovered["userAgent"] == "IndependentPython/1.0" and recovered["extranonce1"] == miner.ex1.hex()
        checked("recovered_block_retains_ua_and_en1_without_btc_address")
        try:
            manage("peers")
            raise AssertionError("Session survived restart")
        except urllib.error.HTTPError as error:
            assert error.code == 401
        with browser.open(auth_request, timeout=10) as response:
            csrf = json.load(response)["csrfToken"]
        assert persistent_peer in manage("peers/export")
        assert manage("auto")["settings"]["targetPeers"] == 17
        checked("restart_recovers_pending_tmp_statistics_peers_and_rotates_session", {"hash": pending_hash, "blocksAccepted": restored["totals"]["blocks_accepted"]})
        pool.wait(timeout=20)
        assert pool.returncode == 0
        evidence["status"] = "passed"
    except Exception as error:
        evidence["status"] = "failed"
        evidence["error"] = str(error)
        evidence["traceback"] = traceback.format_exc()
        print(evidence["traceback"], file=sys.stderr)
        if (artifact_dir / "pool.log").exists():
            print((artifact_dir / "pool.log").read_text(errors="replace")[-9000:], file=sys.stderr)
    finally:
        if fake_peer:
            fake_peer.close()
        for miner in miners:
            miner.close()
        if pool and pool.poll() is None:
            pool.terminate()
            try:
                pool.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pool.kill()
                pool.wait()
        if core and core.poll() is None:
            try:
                RPC(rpc_port, user, password)("stop")
                core.wait(timeout=15)
            except Exception:
                core.terminate()
                core.wait(timeout=10)
        if proxy:
            proxy.close()
        core_log.close()
        pool_log.close()
        evidence["duration_seconds"] = round(time.monotonic() - started, 3)
        (artifact_dir / "result.json").write_text(json.dumps(evidence, indent=2, ensure_ascii=False), encoding="utf-8")
        (ROOT / "artifacts" / "regtest-latest.json").write_text(json.dumps({**evidence, "artifact_dir": str(artifact_dir)}, indent=2, ensure_ascii=False), encoding="utf-8")
        print("Evidence:", artifact_dir / "result.json", flush=True)
    return 0 if evidence["status"] == "passed" else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out" / "bin" / ("zig-solopool.exe" if os.name == "nt" else "zig-solopool"))
    parser.add_argument("--benchmark-shares", type=int, choices=range(0, 1001), default=32, metavar="0..1000")
    sys.exit(run(parser.parse_args()))
