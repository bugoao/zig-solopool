"""Serve an isolated, disposable Core regtest pool for manual dashboard checks."""
from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import time
import urllib.request
import uuid
from pathlib import Path

from integration import ROOT, RPC, Miner, available_port, until


def run(args):
    directory = ROOT / "artifacts" / ("dev-" + time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(3))
    data = directory / "bitcoin"
    data.mkdir(parents=True)
    rpc_port, p2p_port, stratum_port, zmq_port = [available_port() for _ in range(4)]
    api_port = args.api_port or available_port()
    password, management_uuid = secrets.token_hex(24), str(uuid.UUID(args.management_uuid)) if args.management_uuid else str(uuid.uuid4())
    core = pool = miner = None
    core_log = open(directory / "bitcoin.log", "wb")
    pool_log = open(directory / "pool.log", "wb")
    try:
        core = subprocess.Popen([
            str(args.bitcoind), "-regtest", "-server=1", f"-datadir={data}",
            "-rpcuser=devpool", f"-rpcpassword={password}", f"-rpcport={rpc_port}",
            "-rpcbind=127.0.0.1", "-rpcallowip=127.0.0.1", f"-port={p2p_port}", "-bind=127.0.0.1",
            "-dnsseed=0", "-fixedseeds=0", "-discover=0", "-listenonion=0", "-connect=0",
            "-fallbackfee=0.0002", f"-zmqpubhashblock=tcp://127.0.0.1:{zmq_port}", "-printtoconsole=1",
        ], stdout=core_log, stderr=subprocess.STDOUT)
        rpc = RPC(rpc_port, "devpool", password)
        until(lambda: rpc("getblockchaininfo"), description="dev Core")
        rpc("createwallet", "development")
        wallet = RPC(rpc_port, "devpool", password, "development")
        payout = wallet("getnewaddress", "fixed-payout", "bech32")
        rpc("generatetoaddress", 101, payout)
        config = {
            "network": "regtest", "bitcoind": {
                "rpc_url": f"http://127.0.0.1:{rpc_port}", "rpc_user": "devpool", "rpc_password": password,
                "rpc_timeout_ms": 3000,
                "p2p_fast_peer": f"127.0.0.1:{p2p_port}", "zmq_block_urls": [f"tcp://127.0.0.1:{zmq_port}"],
            },
            "coinbase": {"address": payout}, "stratum": {"listen_port": stratum_port, "idle_timeout_secs": 300},
            "difficulty": {"min": 1e-12, "max": 1e12, "default": 1e-12, "retarget_time_secs": 120},
            "runtime": {"data_dir": str(directory / "pool-data"), "stats_interval_secs": 2},
            "api": {"listen_port": api_port, "p2p_fast_peer_uuid": management_uuid},
            "p2p": {"auto_enabled": False},
        }
        config_path = directory / "config.local.json"
        config_path.write_text(json.dumps(config, indent=2), encoding="utf-8")
        binary = directory / args.pool.name
        shutil.copy2(args.pool, binary)
        pool = subprocess.Popen([str(binary), "--config", str(config_path), "--run-for", str(args.duration)], cwd=ROOT, stdout=pool_log, stderr=subprocess.STDOUT)
        base = f"http://127.0.0.1:{api_port}"

        def public(path):
            if pool.poll() is not None:
                raise AssertionError(f"Dev pool exited {pool.returncode}; see {directory / 'pool.log'}")
            with urllib.request.urlopen(base + path, timeout=3) as response:
                return json.load(response)

        until(lambda: public("/readyz")["ready"], description="dev pool readiness")
        miner = Miner(stratum_port, "development.worker")
        job = miner.initialize()
        fields, found_hash, _, _ = miner.solve(job)
        assert miner.request("mining.submit", fields)["result"] is True
        until(lambda: rpc("getbestblockhash") == found_hash, description="dev Stratum block")
        until(lambda: public("/api/p2p/activity")["status"]["connectedPeers"] > 0, description="dev P2P")
        rpc("generatetoaddress", 1, payout)
        until(lambda: public("/api/p2p/activity")["events"], description="dev P2P activity")
        manifest = {
            "dashboard": base + "/", "management": base + "/p2p-fast-peers", "uuid": management_uuid,
            "directory": str(directory), "config": str(config_path), "pool_pid": pool.pid, "core_pid": core.pid,
            "runner_pid": os.getpid(),
            "expires_after_seconds": args.duration,
        }
        (directory / "server.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        (ROOT / "artifacts" / "dev-latest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        print(json.dumps(manifest), flush=True)
        while pool.poll() is None:
            time.sleep(15)
            if pool.poll() is None:
                miner.request("mining.ping", [])
        if pool.returncode:
            raise RuntimeError(f"Dev pool exited {pool.returncode}")
    finally:
        if miner:
            miner.close()
        if pool and pool.poll() is None:
            pool.terminate()
            pool.wait(timeout=10)
        if core and core.poll() is None:
            try:
                RPC(rpc_port, "devpool", password)("stop")
                core.wait(timeout=15)
            except Exception:
                core.terminate()
                core.wait(timeout=10)
        core_log.close()
        pool_log.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/bin/zig-solopool.exe")
    parser.add_argument("--api-port", type=int, default=0)
    parser.add_argument("--duration", type=int, default=7200)
    parser.add_argument("--management-uuid", default=None)
    run(parser.parse_args())
