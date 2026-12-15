"""Compare management polling, persistence writes and INFO logs during reconnects."""
from __future__ import annotations

import argparse
import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fanout import percentiles
from integration import Core, Pool, until
from matrix_support import Evidence
from p2p_harness import PeerServer


def sample(core, work, binary, peers, seconds, overview):
    config = core.config()
    config["log_level"] = "info"
    config["p2p"]["enabled"] = True
    config["bitcoind"]["p2p_fast_peer"] = f"127.0.0.1:{core.p2p_port}"
    pool = Pool(binary, work, config, duration=90, console_control=True)
    try:
        pool.manage("peers/import", "POST", [peer.endpoint for peer in peers])
        until(lambda: all(peer.ready.is_set() for peer in peers), description="all flapping peers attempted handshake")
        files = [work / "data" / name for name in ("p2p-fast-addresses.json", "p2p-fast-auto.json", "p2p-fast-peers.json")]
        versions = [{path.stat().st_mtime_ns} for path in files]
        started = time.perf_counter()

        def poll(route):
            value = pool.manage(route)
            if route == "overview":
                assert value["auto"]["available"] is False
            elif route == "auto":
                assert value["available"] is False
            else:
                assert value
            return time.perf_counter()

        times = []
        routes = ("overview",) if overview else ("peers", "auto")
        with ThreadPoolExecutor(max_workers=4 * len(routes)) as workers:
            while time.perf_counter() - started < seconds:
                cycle = time.perf_counter()
                refreshes = []
                for _ in range(4):
                    requested = time.perf_counter()
                    refreshes.append((requested, [workers.submit(poll, route) for route in routes]))
                for requested, requests in refreshes:
                    times.append((max(request.result() for request in requests) - requested) * 1000)
                for path, timestamps in zip(files, versions):
                    timestamps.add(path.stat().st_mtime_ns)
                time.sleep(max(0, .2 - (time.perf_counter() - cycle)))
        pool.stop()
        logs = (work / "pool.log").read_text(encoding="utf-8").splitlines()
        return {
            "page_refresh": percentiles(times), "requests_per_page": 1 if overview else 2,
            "state_writes_observed": len(versions[0]) - 1, "candidate_writes_observed": len(versions[1]) - 1,
            "mirror_writes_observed": len(versions[2]) - 1,
            "peer_lifecycle_info_lines": sum(bool(re.search(r" INFO p2p fast (?:configured )?peer ", line)) for line in logs),
            "startup_summaries": sum(" INFO p2p manager started " in line for line in logs),
        }
    finally:
        pool.close()


def run(args):
    parameters = {"seconds_per_build": args.seconds, "flapping_peers": 4, "concurrent_clients": 4}
    if args.baseline:
        parameters["baseline_sha256"] = hashlib.sha256(args.baseline.read_bytes()).hexdigest()
    evidence = Evidence("p2p-load", args.pool, parameters)
    core = None
    peers = []
    try:
        core = Core(evidence.directory, args.bitcoind)
        peers = [PeerServer(fault="bad_ping") for _ in range(4)]
        if args.baseline:
            baseline = sample(core, evidence.directory / "baseline", args.baseline, peers, args.seconds, False)
            evidence.check("baseline_flapping_peers_and_two_route_refresh", baseline)
            core.drain_longpolls()
        before = [peer.connections for peer in peers]
        final = sample(core, evidence.directory / "final", args.pool, peers, args.seconds, True)
        assert all(peer.connections - count > 2 for peer, count in zip(peers, before))
        assert final["peer_lifecycle_info_lines"] == 0 and final["startup_summaries"] == 1
        assert final["state_writes_observed"] == final["candidate_writes_observed"] == final["mirror_writes_observed"] == 0
        evidence.check("single_route_refresh_quiet_info_and_no_idle_state_writes_during_reconnects", final)
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        for peer in peers:
            peer.close()
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--bitcoind", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=16)
    raise SystemExit(0 if run(parser.parse_args()) else 1)
