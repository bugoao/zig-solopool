"""Shared Core and pool lifecycle and independent protocol clients."""
from __future__ import annotations

import base64
import copy
import hashlib
import http.cookiejar
import json
import os
import secrets
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_port_lock = threading.Lock()
_claimed_ports = set()


def sha256d(data):
    return hashlib.sha256(hashlib.sha256(data).digest()).digest()


def available_port():
    with _port_lock:
        for _ in range(128):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
                if port not in _claimed_ports:
                    _claimed_ports.add(port)
                    return port
    raise RuntimeError("Unable to allocate an unclaimed loopback port after 128 attempts")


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


def submit_share_after_confirmation(miner, block_hash, data_dir):
    """Leave a share for the shutdown save after the block snapshot is committed."""
    snapshot = data_dir / "stats.json"
    pending = data_dir / "pending-blocks" / f"{block_hash}.json"
    until(lambda: snapshot.is_file() and not pending.exists(), description="confirmed block saved and removed from queue")
    confirmed = json.loads(snapshot.read_bytes())
    assert confirmed["totals"]["blocks_accepted"] == 1
    assert any(block["hash"] == block_hash and block["accepted"] for block in confirmed["blocks"])
    fields, _, _, _ = miner.solve(miner.wait_job(previous_hash=block_hash), want_block=False)
    assert miner.request("mining.submit", fields)["result"] is True
    assert json.loads(snapshot.read_bytes())["totals"]["accepted"] < 2


class Core:
    def __init__(self, directory, bitcoind, ipv6=False, *, zmq_topics=("hashblock", "rawblock")):
        self.directory = directory
        self.process = None
        data = directory / "bitcoin"
        data.mkdir(parents=True)
        self.rpc_port, self.p2p_port, self.zmq_port = [available_port() for _ in range(3)]
        self.password = secrets.token_hex(24)
        self.log = open(directory / "core.log", "wb")
        command = [
            str(bitcoind), "-regtest", "-server=1", f"-datadir={data}", "-rpcuser=matrix",
            f"-rpcpassword={self.password}", f"-rpcport={self.rpc_port}", f"-port={self.p2p_port}",
            "-rpcbind=127.0.0.1", "-rpcallowip=127.0.0.1", "-bind=127.0.0.1", "-dnsseed=0", "-fixedseeds=0",
            "-discover=0", "-listenonion=0", "-connect=0", "-fallbackfee=0.0002", "-rpcthreads=16", "-rpcworkqueue=128",
            "-printtoconsole=1",
            *(f"-zmqpub{topic}=tcp://127.0.0.1:{self.zmq_port}" for topic in zmq_topics),
        ]
        if ipv6:
            command.append(f"-bind=[::1]:{self.p2p_port}")
        self.rpc = RPC(self.rpc_port, "matrix", self.password)
        try:
            self.process = subprocess.Popen(command, stdout=self.log, stderr=subprocess.STDOUT)
            until(lambda: self.rpc("getblockchaininfo"), description="isolated matrix Core")
            self.rpc("createwallet", "matrix")
            self.wallet = RPC(self.rpc_port, "matrix", self.password, "matrix")
            self.payout = self.wallet("getnewaddress", "fixed-payout", "bech32")
            self.rpc("generatetoaddress", 101, self.payout)
        except BaseException:
            self.close()
            raise

    def config(self):
        return {
            "network": "regtest", "log_level": "debug",
            "bitcoind": {"rpc_url": f"http://127.0.0.1:{self.rpc_port}", "rpc_user": "matrix", "rpc_password": self.password, "rpc_timeout_ms": 3000},
            "coinbase": {"address": self.payout},
            "difficulty": {"min": 1e-12, "default": 1e-12, "retarget_time_secs": 120},
            "stratum": {"listen_port": available_port(), "idle_timeout_secs": 120},
            "api": {"listen_port": available_port(), "p2p_fast_peer_uuid": "11111111-1111-4111-8111-111111111111"},
            "p2p": {"enabled": False, "auto_enabled": False},
        }

    def drain_longpolls(self):
        # Core can keep a disconnected client's longpoll running. Between
        # short-lived test cohorts, release those requests with a real block;
        # otherwise the next cohort can exhaust Core's RPC worker threads.
        self.rpc("generatetoaddress", 1, self.payout)
        until(lambda: not any(command["method"] == "getblocktemplate"
                              for command in self.rpc("getrpcinfo")["active_commands"]),
              description="previous cohort's Core longpolls drained")

    def close(self):
        try:
            if self.process and self.process.poll() is None:
                try:
                    self.rpc("stop")
                    self.process.wait(timeout=20)
                except Exception:
                    self.process.terminate()
                    self.process.wait(timeout=10)
        finally:
            self.log.close()


class Pool:
    def __init__(self, binary, directory, config, duration=15, console_control=False, *, data_dir=None):
        self.directory = directory
        self.binary = Path(binary).resolve()
        self.data_dir = directory / "data" if data_dir is None else data_dir
        directory.mkdir(parents=True, exist_ok=True)
        self.config = copy.deepcopy(config)
        runtime = self.config.setdefault("runtime", {})
        runtime["data_dir"] = str(self.data_dir)
        runtime.setdefault("stats_interval_secs", 1)
        self.file = directory / "config.local.json"
        self.file.write_text(json.dumps(self.config), encoding="utf-8")
        self.console_control = console_control
        self.base = f"http://127.0.0.1:{self.config['api']['listen_port']}"
        self.process = None
        self.log = open(directory / "pool.log", "wb")
        try:
            self.start(duration)
        except BaseException:
            self.close()
            raise

    def start(self, duration):
        assert self.process is None or self.process.poll() is not None
        command = [str(self.binary), "--config", str(self.file), "--run-for", str(duration)]
        options = {}
        if self.console_control and os.name == "nt":
            # A hidden console owns the child group; the helper sends CTRL_BREAK.
            (self.directory / "stop").unlink(missing_ok=True)
            command = [sys.executable, str(ROOT / "tests/control_runner.py"), str(self.directory), *command]
            startup = subprocess.STARTUPINFO()
            startup.dwFlags = subprocess.STARTF_USESHOWWINDOW
            startup.wShowWindow = 0
            options = {"creationflags": subprocess.CREATE_NEW_CONSOLE, "startupinfo": startup}
        self.process = subprocess.Popen(command, cwd=ROOT, stdout=self.log, stderr=subprocess.STDOUT, **options)
        until(lambda: self.get("/readyz")["ready"], description="pool readiness")

    def get(self, path):
        if self.process.poll() is not None:
            raise AssertionError(f"Pool exited {self.process.returncode}; {(self.directory / 'pool.log').read_text(errors='replace')[-3500:]}")
        with urllib.request.urlopen(self.base + path, timeout=4) as response:
            return json.load(response)

    def miner(self, name="matrix.worker", rolling=True, *, timeout=15, suggested_difficulty=None):
        miner = Miner(self.config["stratum"]["listen_port"], name)
        miner.socket.settimeout(timeout)
        try:
            return miner, miner.initialize(rolling=rolling, suggested_difficulty=suggested_difficulty)
        except BaseException:
            miner.close()
            raise

    def manage(self, path, method="GET", payload=None):
        if not hasattr(self, "admin"):
            self.admin = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
            request = urllib.request.Request(self.base + "/api/p2p-fast/authenticate",
                data=json.dumps({"uuid": self.config["api"]["p2p_fast_peer_uuid"]}).encode(),
                headers={"Content-Type": "application/json", "Origin": self.base}, method="POST")
            with self.admin.open(request, timeout=5) as response:
                self.csrf = json.load(response)["csrfToken"]
        request = urllib.request.Request(self.base + "/api/p2p-fast/" + path,
            data=None if payload is None else json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", "Origin": self.base, "X-P2P-CSRF-Token": self.csrf}, method=method)
        with self.admin.open(request, timeout=10) as response:
            return json.load(response)

    def wait(self, timeout=25):
        self.process.wait(timeout=timeout)
        assert self.process.returncode == 0, (self.directory / "pool.log").read_text(errors="replace")[-5000:]

    def stop(self):
        if self.process.poll() is not None:
            return
        if self.console_control and os.name == "nt":
            (self.directory / "stop").write_text("stop")
            self.wait()
        elif os.name != "nt":
            self.process.send_signal(signal.SIGTERM)
            self.wait()
        else:
            self.wait(timeout=150)

    def close(self):
        try:
            if self.process is not None and self.process.poll() is None:
                if self.console_control:
                    self.stop()
                else:
                    self.process.terminate()
                    try:
                        self.process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        self.process.kill()
                        self.process.wait()
        finally:
            self.log.close()
