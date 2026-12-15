"""Real Core matrix: extranonce, BIP310, ZMTP faults, management and shutdown."""
from __future__ import annotations

import argparse
import concurrent.futures
from contextlib import closing
import json
import os
import subprocess
import time
from pathlib import Path

from integration import Core, Pool, ROOT, submit_share_after_confirmation, until
from matrix_support import Evidence
from protocol_harness import RpcProxy
from zmq_harness import Publisher


def check_extranonces(args, core, evidence):
    directory = evidence.directory

    def extranonce_case(pair):
        ex1, ex2 = pair
        config = core.config()
        config["stratum"].update(extranonce1_size=ex1, extranonce2_size=ex2)
        pool = Pool(args.pool, directory / f"extranonce-{ex1}-{ex2}", config, duration=4)
        miners = []
        try:
            for rolling in (True, False):
                miner, job = pool.miner("en.worker." + str(rolling), rolling=rolling)
                miners.append(miner)
                assert len(miner.ex1) == ex1 and miner.ex2_size == ex2
                fields, _, _, _ = miner.solve(job, extra_seed=1, want_block=False)
                assert miner.request("mining.submit", fields)["result"] is True
                assert miner.request("mining.submit", fields)["error"][0] == 22
                fields[2] += "00"
                assert miner.request("mining.submit", fields)["error"][0] == 20
            assert miners[0].ex1 != miners[1].ex1
            for miner in miners:
                miner.close()
            miners.clear()
            pool.wait(timeout=15)
            state = json.loads((pool.directory / "data/stats.json").read_text())
            assert state["totals"]["accepted"] == 2
            assert state["totals"]["duplicates"] == 2
            return [ex1, ex2]
        finally:
            for miner in miners:
                miner.close()
            pool.close()

    pairs = [(a, b) for a in range(1, 9) for b in range(1, 9)]
    cases = evidence.result["extranonce_cases"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        for offset in range(0, len(pairs), 4):
            for pair in executor.map(extranonce_case, pairs[offset:offset + 4]):
                cases.append({"sizes": pair, "passed": True, "miners": 2})
            core.drain_longpolls()
            evidence.save()
            print(f"PASS extranonce matrix {len(cases)}/64", flush=True)
    evidence.check("all_64_extranonce_pairs_with_rolling_and_legacy_miner", {"pairs": len(cases), "miners": len(cases) * 2, "core_longpolls_drained_after_each_cohort": True})


def check_zmtp(args, core, evidence):
    directory = evidence.directory
    with closing(Publisher()) as publisher:
        config = core.config()
        config["bitcoind"]["zmq_block_urls"] = [publisher.url]
        pool = Pool(args.pool, directory / "zmtp", config, duration=50)
        try:
            before = pool.get("/api/stats")["zmqNotifications"]
            for mode in ("bad_greeting", "wrong_socket_type", "oversized", "partial_frame", "partial_multipart", "wrong_topic_length", "wrong_sequence"):
                publisher.exchange(mode)
                assert pool.get("/api/stats")["zmqNotifications"] == before
                evidence.check("zmtp_rejects_" + mode)
            block_hash = core.rpc("getbestblockhash")
            raw = bytes.fromhex(core.rpc("getblock", block_hash, 0))
            publisher.exchange("valid_fragmented", raw)
            until(lambda: pool.get("/api/stats")["zmqNotifications"] == before + 2, description="fragmented hashblock/rawblock after faults")
            evidence.check("zmtp_fragmented_hashblock_rawblock_unknown_topic_ping_and_recovery")
            pool.wait(timeout=60)
        finally:
            pool.close()


def check_shutdown(args, core, evidence):
    directory = evidence.directory
    config = core.config()
    config["runtime"] = {"stats_interval_secs": 86400}
    config["p2p"]["enabled"] = True
    config["bitcoind"].update(p2p_fast_peer=f"127.0.0.1:{core.p2p_port}",
                               zmq_block_urls=[f"tcp://127.0.0.1:{core.zmq_port}"])
    pool = Pool(args.pool, directory / "console-stop", config, duration=60, console_control=True)
    try:
        miner, job = pool.miner()
        try:
            fields, block_hash, _, _ = miner.solve(job)
            assert miner.request("mining.submit", fields)["result"] is True
            until(lambda: core.rpc("getbestblockhash") == block_hash, description="pre-shutdown Core acceptance")
            until(lambda: pool.get("/api/stats")["totals"]["blocks_accepted"] == 1, description="pre-shutdown accepted statistics")
            until(lambda: "ZMQ connected" in (pool.directory / "pool.log").read_text(), description="shutdown ZMQ connection")
            submit_share_after_confirmation(miner, block_hash, pool.data_dir)
            stop_started = time.monotonic()
            pool.stop()
            stop_seconds = round(time.monotonic() - stop_started, 3)
            miner.socket.settimeout(2)
            while miner.socket.recv(65536):
                pass
        finally:
            miner.close()
        state = json.loads((pool.directory / "data/stats.json").read_text())
        assert state["totals"]["blocks_accepted"] == 1 and state["totals"]["accepted"] == 2
        evidence.check("os_control_event_joins_and_persists_final_statistics", {
            "signal": "CTRL_BREAK" if os.name == "nt" else "SIGTERM", "stop_seconds": stop_seconds,
            "periodic_statistics_disabled": True, "confirmation_snapshot_before_shutdown": True,
            "live_miner_closed": True, "core_zmq_connected": True})
    finally:
        pool.close()

    proxy = RpcProxy(core.rpc)
    proxy.release_submissions.clear()
    config = core.config()
    config["bitcoind"]["rpc_url"] = f"http://127.0.0.1:{proxy.port}"
    config["runtime"] = {"stats_interval_secs": 86400}
    pending_directory = directory / "inflight-stop"
    pool = None
    try:
        pool = Pool(args.pool, pending_directory, config, duration=60, console_control=True)
        miner, job = pool.miner()
        try:
            fields, block_hash, _, _ = miner.solve(job)
            assert miner.request("mining.submit", fields)["result"] is True
            assert proxy.submit_started.wait(5), "submit RPC was not in flight"
            pool.stop()
        finally:
            miner.close()
        state = json.loads((pending_directory / "data/stats.json").read_text())
        assert state["totals"]["blocks_found"] == 1 and state["totals"]["blocks_accepted"] == 0
        assert (pending_directory / "data/pending-blocks" / (block_hash + ".json")).is_file()
        proxy.release_submissions.set()
        until(lambda: core.rpc("getbestblockhash") == block_hash, description="released in-flight Core submit")
        pool.start(duration=60)
        until(lambda: pool.get("/api/stats")["totals"]["blocks_accepted"] == 1, description="pending block accepted on restart")
        until(lambda: not list((pending_directory / "data/pending-blocks").glob("*.json*")),
              description="confirmed snapshot saved and pending files removed")
        pool.stop()
        state = json.loads((pending_directory / "data/stats.json").read_text())
        assert state["totals"]["blocks_found"] == 1 and state["totals"]["blocks_accepted"] == 1
        evidence.check("os_control_cancels_inflight_submit_persists_candidate_and_recovers_once")
    finally:
        if pool:
            pool.close()
        proxy.close()


def run(args):
    suite = "extranonce" if args.extranonce_only else "shutdown" if args.shutdown_only else "zmtp" if args.zmtp_only else "extended"
    evidence = Evidence(suite, args.pool)
    evidence.result.update(suite=suite, extranonce_cases=[])
    try:
        with closing(Core(evidence.directory, args.bitcoind)) as core:
            evidence.result["bitcoin_version"] = subprocess.check_output([str(args.bitcoind), "--version"], text=True).splitlines()[0]
            if not (args.zmtp_only or args.shutdown_only):
                check_extranonces(args, core, evidence)
            if not (args.extranonce_only or args.shutdown_only):
                check_zmtp(args, core, evidence)
            if not (args.extranonce_only or args.zmtp_only):
                check_shutdown(args, core, evidence)
    except BaseException as error:
        return evidence.finish(error)
    return evidence.finish()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--shutdown-only", action="store_true", help="Run only the OS stop/final-save/in-flight recovery scenarios")
    selection.add_argument("--zmtp-only", action="store_true", help="Run only the ZMTP fault and recovery scenarios")
    selection.add_argument("--extranonce-only", action="store_true", help="Run only all 64 extranonce-size pairs")
    raise SystemExit(0 if run(parser.parse_args()) else 1)
