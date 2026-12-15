"""Exercise candidate durability, RPC response validation and bounded restart on real Core."""
from __future__ import annotations

import argparse
import json
import os
from contextlib import ExitStack, closing
from pathlib import Path
from queue import Queue
from threading import Event

from integration import Core, Pool, until
from matrix_support import Evidence
from protocol_harness import RpcProxy
from rpc_readiness import readiness


def crash_recovery(args, core, proxy, config, evidence):
    directory = evidence.directory / "crash"
    proxy.release_submissions.clear()
    proxy.reject_submissions.set()
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        miner, job = pool.miner()
        with closing(miner):
            fields, block_hash, _, _ = miner.solve(job)
            pending = pool.data_dir / "pending-blocks" / (block_hash + ".json")
            assert miner.request("mining.submit", fields)["result"] is True
            pool.process.kill()
            pool.process.wait(timeout=10)
            assert pending.is_file(), "ACK without recoverable candidate"
    proxy.release_submissions.set()
    assert core.rpc("getbestblockhash") != block_hash
    proxy.reject_submissions.clear()
    with closing(Pool(args.pool, directory, config, duration=60)):
        until(lambda: core.rpc("getbestblockhash") == block_hash and not pending.exists(),
              description="recovery after kill immediately following ACK")
    evidence.check("ack_survives_immediate_process_kill_and_restart")


def capacity(args, core, proxy, config, evidence):
    directory = evidence.directory / "capacity"
    config["runtime"]["max_pending_blocks"] = 1
    proxy.submit_started.clear()
    proxy.release_submissions.clear()
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        miner, job = pool.miner()
        with closing(miner):
            first, first_hash, _, _ = miner.solve(job, extra_seed=1)
            second, second_hash, _, _ = miner.solve(job, extra_seed=2)
            assert miner.request("mining.submit", first)["result"] is True
            assert proxy.submit_started.wait(3)
            response = miner.request("mining.submit", second)
            assert response["result"] is False and response["error"][0] == 20, response
            status, body = readiness(pool)
            assert status == 503 and not body["ready"] and body["rpc"] and body["storage"], (status, body)
            assert body["submission"] == {"available": False, "pending": 1, "capacity": 1, "rejected": 1}, body
            stats = pool.get("/api/stats")
            assert not stats["ready"] and stats["submission"] == body["submission"]
            assert miner.request("mining.ping", [])["result"] is True
            assert not (pool.data_dir / "pending-blocks" / (second_hash + ".json")).exists()
            proxy.release_submissions.set()
            until(lambda: core.rpc("getbestblockhash") == first_hash, description="first candidate accepted")
            until(lambda: readiness(pool)[0] == 200, description="capacity restored after cleanup")
            assert pool.get("/readyz")["submission"] == {"available": True, "pending": 0, "capacity": 1, "rejected": 1}
    evidence.check("inflight_candidate_counts_towards_limit_and_busy_miner_stays_connected")


def overlap(args, core, proxy, config, evidence):
    config["bitcoind"]["rpc_timeout_ms"] = 10000
    retry, first, release = Event(), Event(), Event()
    with closing(Pool(args.pool, evidence.directory / "overlap", config, duration=60)) as pool:
        miner, job = pool.miner()
        with closing(miner):
            a, _, _, header_a = miner.solve(job, extra_seed=1)
            b, _, _, header_b = miner.solve(job, extra_seed=2)
            c, winner, _, _ = miner.solve(job, extra_seed=3)

            def submit(block):
                if block.startswith(header_a.hex()):
                    if proxy.call_count("submitblock") == 1:
                        return "inconclusive"
                    retry.set()
                elif block.startswith(header_b.hex()):
                    first.set()
                else:
                    return core.rpc("submitblock", block)
                if not release.wait(9):
                    raise RuntimeError("Timed out releasing blocked submissions")
                return "test-reject"

            proxy.submit_result = submit
            try:
                assert miner.request("mining.submit", a)["result"] is True
                assert retry.wait(3), "retry did not start"
                assert miner.request("mining.submit", b)["result"] is True
                assert first.wait(2), "retry blocked a new candidate"
                assert miner.request("mining.submit", c)["result"] is True
                until(lambda: core.rpc("getbestblockhash") == winner, timeout=2,
                      description="a second first attempt before releasing either blocked RPC")
            finally:
                release.set()
            until(lambda: not list((pool.data_dir / "pending-blocks").glob("*.json*")),
                  description="all three submissions cleaned up")
            assert proxy.call_count("submitblock") == 4
            assert pool.get("/api/stats")["totals"]["blocks_accepted"] == 1
    evidence.check("two_first_submissions_overlap_while_a_retry_is_blocked")


def backlog(args, core, proxy, config, evidence):
    directory = evidence.directory / "backlog"
    config["runtime"]["max_pending_blocks"] = 3
    proxy.reject_submissions.set()
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        miner, job = pool.miner()
        pending = pool.data_dir / "pending-blocks"
        with closing(miner):
            for seed in range(3):
                fields, _, _, _ = miner.solve(job, extra_seed=seed)
                assert miner.request("mining.submit", fields)["result"] is True
        until(lambda: len(list(pending.glob("*.json"))) == 3, description="three durable candidates")
    files = list(pending.glob("*.json"))
    blocks = {json.loads(path.read_text())["block"] for path in files}
    files[0].rename(files[0].with_suffix(".json.tmp"))
    config["runtime"]["max_pending_blocks"] = 1
    proxy.reject_submissions.clear()
    seen = []

    def observe(block):
        result = core.rpc("submitblock", block) if seen else "inconclusive"
        seen.append((block, result))
        return result

    proxy.submit_result = observe
    with closing(Pool(args.pool, directory, config, duration=60)):
        until(lambda: not list(pending.glob("*.json*")), description="all saved candidates drained")
        # Core may first report inconclusive for a valid sibling of the active tip.
        assert {block for block, _ in seen} == blocks
        for block in blocks:
            results = [result for submitted, result in seen if submitted == block]
            assert results[-1] in (None, "duplicate"), results
            assert all(r in ("inconclusive", "duplicate-inconclusive") for r in results[:-1]), results
        assert len(seen) >= 4
        assert core.rpc("getbestblockhash") in {path.stem for path in files}
    proxy.submit_result = None
    evidence.check("lowered_capacity_drains_all_previous_candidates_including_tmp_and_retry")


def malformed(args, core, proxy, config, evidence):
    directory = evidence.directory / "protocol"
    requests, replies = Queue(), Queue()

    def reply(response):
        requests.put(response)
        return replies.get(timeout=5)

    proxy.submit_result = lambda block: None
    proxy.submit_response = reply
    try:
        with closing(Pool(args.pool, directory, config, duration=60)) as pool:
            miner, job = pool.miner()
            with closing(miner):
                fields, block_hash, _, _ = miner.solve(job)
                assert miner.request("mining.submit", fields)["result"] is True
                pending = pool.data_dir / "pending-blocks" / (block_hash + ".json")
                requests.get(timeout=5)
                for bad in ({}, {"id": 1, "result": False}, {"id": 2, "result": None}):
                    replies.put(bad)
                    until(lambda: not requests.empty() or not pending.exists(), timeout=5,
                          description="retry after malformed response")
                    assert pending.exists(), f"lost candidate after {bad}"
                    requests.get(timeout=5)
                    assert pool.get("/api/stats")["totals"]["blocks_accepted"] == 0
                    assert core.rpc("getbestblockhash") != block_hash
                proxy.submit_result = proxy.submit_response = None
                replies.put({"id": 1, "result": "inconclusive"})
                until(lambda: core.rpc("getbestblockhash") == block_hash and not pending.exists(),
                      description="automatic resubmission to real Core")
                assert pool.get("/api/stats")["totals"]["blocks_accepted"] == 1
        evidence.check("missing_wrong_type_and_mismatched_id_are_retryable_and_never_counted")
    finally:
        replies.put({})
        proxy.submit_result = proxy.submit_response = None


def storage_failure(args, core, proxy, config, evidence):
    directory = evidence.directory / "storage"
    proxy.reject_submissions.set()
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        miner, job = pool.miner()
        with closing(miner):
            fields, block_hash, _, _ = miner.solve(job)
            pending = pool.data_dir / "pending-blocks"
            pending.rmdir()
            pending.write_text("unavailable")
            response = miner.request("mining.submit", fields)
            assert response["result"] is False and response["error"][0] == 20, response
            assert not pool.get("/api/stats")["ready"]
            assert miner.request("mining.ping", [])["result"] is True
            pending.unlink()
            pending.mkdir()
            until(lambda: (pending / (block_hash + ".json")).exists(), description="storage retry")
            proxy.reject_submissions.clear()
            until(lambda: core.rpc("getbestblockhash") == block_hash and pool.get("/readyz")["ready"],
                  description="recovered storage and block")
    evidence.check("simultaneous_disk_and_core_failure_never_acknowledged_as_success")


def retry_checkpoint(args, core, proxy, config, evidence):
    directory = evidence.directory / "retry-checkpoint"
    proxy.release_submissions.clear()
    proxy.submit_result = lambda block: "prev-blk-not-found"
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        miner, job = pool.miner()
        with closing(miner):
            fields, block_hash, _, _ = miner.solve(job)
            assert miner.request("mining.submit", fields)["result"] is True
            assert proxy.submit_started.wait(3)
            pending = pool.data_dir / "pending-blocks" / (block_hash + ".json")
            tmp = pending.with_suffix(".json.tmp")
            initial = json.loads(pending.read_bytes())
            assert initial["attempts"] == 0
            with ExitStack() as blocker:
                # A Windows reader denies replacement. On POSIX, block creation of the temporary file.
                if os.name == "nt":
                    blocker.enter_context(pending.open("rb"))
                else:
                    tmp.mkdir()
                    blocker.callback(tmp.rmdir)
                proxy.release_submissions.set()
                until(lambda: not pool.get("/api/stats")["ready"], timeout=5,
                      description="retry checkpoint failure reported")
                assert json.loads(pending.read_bytes()) == initial
            until(lambda: pool.get("/readyz")["storage"], timeout=5,
                  description="storage readiness after retry checkpoint obstruction removed")
            saved = json.loads(pending.read_bytes())
            assert saved["attempts"] >= 1 and saved["block"] == initial["block"]
            assert not tmp.exists() and core.rpc("getbestblockhash") != block_hash
            proxy.submit_result = None
            until(lambda: core.rpc("getbestblockhash") == block_hash and not pending.exists(),
                  description="Core acceptance after retry checkpoint recovery")
            assert pool.get("/api/stats")["totals"]["blocks_accepted"] == 1
    evidence.check("retry_checkpoint_recovers_after_transient_storage_failure_while_parent_missing")


def storage_recovery_before_ack(args, core, proxy, config, evidence):
    directory = evidence.directory / "storage-before-ack"
    proxy.release_submissions.clear()
    proxy.submit_result = lambda block: "inconclusive"
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        miner, job = pool.miner()
        with closing(miner):
            pending_dir = pool.data_dir / "pending-blocks"
            pending_dir.rmdir()
            pending_dir.write_text("unavailable", encoding="utf-8")
            fields, block_hash, _, _ = miner.solve(job)
            serial = miner.send("mining.submit", fields)
            assert proxy.submit_started.wait(3)
            until(lambda: not pool.get("/api/stats")["ready"], timeout=5,
                  description="initial candidate storage failure before submit response")
            pending_dir.unlink()
            pending_dir.mkdir()
            proxy.release_submissions.set()
            response = miner.response(serial)
            assert response["result"] is True and response["error"] is None, response
            pending = pending_dir / f"{block_hash}.json"
            assert json.loads(pending.read_bytes())["attempts"] >= 1
            assert core.rpc("getbestblockhash") != block_hash
            proxy.submit_result = None
            until(lambda: core.rpc("getbestblockhash") == block_hash and not pending.exists(),
                  description="candidate accepted after durable ACK recovery")
            assert pool.get("/api/stats")["totals"]["blocks_accepted"] == 1
    evidence.check("recovered_initial_storage_is_durable_before_retry_acknowledgment")


def corrupt(args, core, proxy, config, evidence):
    directory = evidence.directory / "corrupt"
    config["runtime"]["max_pending_blocks"] = 1
    pending = directory / "data/pending-blocks"
    pending.mkdir(parents=True)
    partial = pending / ("0" * 64 + ".json.tmp")
    partial.write_bytes(b'{"block":')
    mismatch = pending / ("1" * 64 + ".json")
    mismatch.write_text(json.dumps({"block": "00" * 81, "height": 102}))
    with closing(Pool(args.pool, directory, config, duration=60)) as pool:
        assert partial.read_bytes() == b'{"block":' and mismatch.exists()
        assert proxy.call_count("submitblock") == 0
        miner, job = pool.miner()
        with closing(miner):
            fields, block_hash, _, _ = miner.solve(job)
            assert miner.request("mining.submit", fields)["result"] is True
            until(lambda: core.rpc("getbestblockhash") == block_hash, description="valid candidate after damaged files")
        assert proxy.call_count("submitblock") == 1
    evidence.check("damaged_tmp_and_wrong_filename_are_preserved_without_consuming_capacity")


def run(args):
    evidence = Evidence("submit-recovery", args.pool)
    try:
        with ExitStack() as stack:
            core = stack.enter_context(closing(Core(evidence.directory, args.bitcoind)))
            for case in (crash_recovery, capacity, overlap, backlog, malformed, storage_failure,
                         retry_checkpoint, storage_recovery_before_ack, corrupt):
                if args.case and case.__name__ != args.case:
                    continue
                with closing(RpcProxy(core.rpc)) as proxy:
                    config = core.config()
                    config["bitcoind"]["rpc_url"] = f"http://127.0.0.1:{proxy.port}"
                    config["runtime"] = {"stats_interval_secs": 86400}
                    case(args, core, proxy, config, evidence)
                core.drain_longpolls()
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    parser.add_argument("--case", choices=("crash_recovery", "capacity", "overlap", "backlog", "malformed",
                                            "storage_failure", "retry_checkpoint",
                                            "storage_recovery_before_ack", "corrupt"))
    raise SystemExit(0 if run(parser.parse_args()) else 1)
