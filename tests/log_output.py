"""Real process log levels, single-line field escaping and identity privacy."""
from __future__ import annotations

import argparse
import json
import re
import socket
from pathlib import Path

from integration import Core, Pool, ROOT, Miner, until
from matrix_support import Evidence
from p2p_harness import PeerServer


def run(args):
    evidence = Evidence("logging", args.pool)
    core = pool = miner = peer = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        config = core.config()
        config["log_level"] = "info"
        pool = Pool(args.pool, evidence.directory / "info", config, duration=60)
        agent = 'Logger "test"\nnext=field\\value\x1b'
        private_name = "PRIVATE_MINER_USERNAME_FOR_LOG_TEST"
        miner = Miner(config["stratum"]["listen_port"], private_name)
        assert miner.request("mining.subscribe", [agent])["error"] is None
        assert miner.request("mining.authorize", [private_name, "x"])["result"] is True
        miner.wait_job()
        miner.close(); miner = None
        path = pool.directory / "pool.log"
        until(lambda: "miner disconnected" in path.read_text(encoding="utf-8"), description="logged miner disconnect")
        logs = path.read_text(encoding="utf-8")
        assert all(" reason=" in line for line in logs.splitlines() if "miner disconnected" in line)
        assert private_name not in logs and core.password not in logs
        pattern = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z\s+(DEBUG|INFO|WARN|ERROR)\s+")
        assert logs.splitlines() and all(pattern.match(line) for line in logs.splitlines())
        encoded = re.findall(r' ua=("(?:\\.|[^"\\])*")', logs)
        assert encoded and all(json.loads(value) == agent for value in encoded)
        assert not any(" DEBUG " in line for line in logs.splitlines())
        evidence.check("info_logs_escape_control_characters_and_omit_private_worker_and_rpc_credentials")
        pool.close(); pool = None
        core.drain_longpolls()

        for level in ("warn", "debug"):
            config = core.config()
            config["log_level"] = level
            pool = Pool(args.pool, evidence.directory / level, config, duration=60)
            with socket.create_connection(("127.0.0.1", config["stratum"]["listen_port"]), timeout=5) as stream:
                stream.sendall(b"{not-json}\n")
            path = pool.directory / "pool.log"
            until(lambda: pool.get("/api/stats")["connections"] == 0, description="malformed miner closed")
            if level == "debug":
                until(lambda: " DEBUG " in path.read_text(encoding="utf-8"), description="debug failure log")
                assert "miner connection closed" in path.read_text(encoding="utf-8")
            else:
                # The initial loading-config diagnostic precedes parsing log_level.
                lines = path.read_text(encoding="utf-8").splitlines()
                assert all("loading config" in line or " INFO " not in line for line in lines)
                assert not any(" DEBUG " in line for line in lines)
            evidence.check(level + "_threshold_filters_runtime_events")
            pool.close(); pool = None
            core.drain_longpolls()

        peer = PeerServer(fault="old_version")
        config = core.config()
        config["log_level"] = "info"
        config["p2p"]["enabled"] = True
        config["bitcoind"]["p2p_fast_peer"] = peer.endpoint
        pool = Pool(args.pool, evidence.directory / "peer-availability", config, duration=70, console_control=True)
        path = pool.directory / "pool.log"

        def logs():
            return path.read_text(encoding="utf-8")

        until(lambda: " WARN p2p listeners offline " in logs(), timeout=37, description="sustained P2P loss warning")
        connections = peer.connections
        until(lambda: peer.connections >= connections + 2, timeout=10, description="continued reconnects after warning")
        assert pool.get("/readyz")["ready"]
        peer.fault = None
        until(lambda: " INFO p2p connections restored " in logs(), description="P2P recovery summary")
        observed = logs()
        assert observed.count(" WARN p2p listeners offline ") == 1
        assert observed.count(" INFO p2p connections restored ") == 1
        assert not re.search(r" INFO p2p fast .*peer ", observed)
        evidence.check("sustained_total_peer_loss_warns_once_then_recovers_with_quiet_retries")
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        if miner:
            miner.close()
        if pool:
            pool.close()
        if peer:
            peer.close()
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    parser.add_argument("--bitcoind", type=Path, required=True)
    options = parser.parse_args()
    options.pool, options.bitcoind = options.pool.resolve(), options.bitcoind.resolve()
    raise SystemExit(0 if run(options) else 1)
