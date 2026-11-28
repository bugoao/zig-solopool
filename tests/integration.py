"""Shared isolated Core/pool lifecycle for extended protocol regressions."""
from __future__ import annotations

import copy
import http.cookiejar
import json
import os
import secrets
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from regtest import ROOT, RPC, Miner, available_port, until


class Core:
    def __init__(self, directory, bitcoind, ipv6=False):
        self.directory = directory
        self.process = None
        self.log = None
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
            f"-zmqpubhashblock=tcp://127.0.0.1:{self.zmq_port}", f"-zmqpubrawblock=tcp://127.0.0.1:{self.zmq_port}", "-printtoconsole=1",
        ]
        if ipv6:
            command.append(f"-bind=[::1]:{self.p2p_port}")
        self.process = subprocess.Popen(command, stdout=self.log, stderr=subprocess.STDOUT)
        self.rpc = RPC(self.rpc_port, "matrix", self.password)
        try:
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
        if self.process and self.process.poll() is None:
            try:
                self.rpc("stop")
                self.process.wait(timeout=20)
            except Exception:
                self.process.terminate()
                self.process.wait(timeout=10)
        if self.log:
            self.log.close()


class Pool:
    def __init__(self, binary, directory, config, duration=15, console_control=False):
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)
        self.config = copy.deepcopy(config)
        runtime = self.config.setdefault("runtime", {})
        runtime["data_dir"] = str(directory / "data")
        runtime.setdefault("stats_interval_secs", 1)
        self.file = directory / "config.local.json"
        self.file.write_text(json.dumps(self.config), encoding="utf-8")
        self.log = open(directory / "pool.log", "wb")
        command = [str(Path(binary).resolve()), "--config", str(self.file), "--run-for", str(duration)]
        self.console_control = console_control
        options = {}
        if console_control and os.name == "nt":
            # A hidden console owns the child group; the helper sends CTRL_BREAK.
            (directory / "stop").unlink(missing_ok=True)
            command = [sys.executable, str(ROOT / "tests/control_runner.py"), str(directory), *command]
            startup = subprocess.STARTUPINFO()
            startup.dwFlags = subprocess.STARTF_USESHOWWINDOW
            startup.wShowWindow = 0
            options = {"creationflags": subprocess.CREATE_NEW_CONSOLE, "startupinfo": startup}
        self.process = subprocess.Popen(command, cwd=ROOT, stdout=self.log, stderr=subprocess.STDOUT, **options)
        self.base = f"http://127.0.0.1:{self.config['api']['listen_port']}"
        try:
            until(lambda: self.get("/readyz")["ready"], description="matrix pool readiness")
        except BaseException:
            self.close()
            raise

    def get(self, path):
        if self.process.poll() is not None:
            raise AssertionError(f"Pool exited {self.process.returncode}; {(self.directory / 'pool.log').read_text(errors='replace')[-3500:]}")
        with urllib.request.urlopen(self.base + path, timeout=4) as response:
            return json.load(response)

    def miner(self, name="matrix.worker", rolling=True):
        miner = Miner(self.config["stratum"]["listen_port"], name)
        miner.socket.settimeout(15)
        try:
            return miner, miner.initialize(rolling=rolling)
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
        if self.process.poll() is None:
            if self.console_control:
                self.stop()
            else:
                self.process.terminate()
                self.process.wait(timeout=10)
        self.log.close()
