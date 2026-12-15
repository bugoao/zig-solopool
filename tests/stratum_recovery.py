"""Real-Core regressions for isolated assignments, bounded rotation and backpressure."""
from __future__ import annotations

import argparse
import json
import socket
from pathlib import Path

from integration import Core, Pool, until
from matrix_support import Evidence


def run(args):
    evidence = Evidence("stratum-recovery", args.pool)
    core = pool = None
    miners = []
    try:
        core = Core(evidence.directory, args.bitcoind)
        config = core.config()
        config["difficulty"].update(retarget_time_secs=3600, retarget_share_burst=65535)
        config["runtime"] = {"max_share_keys": 64}
        pool = Pool(args.pool, evidence.directory / "assignments", config, duration=120)
        a, original = pool.miner("isolation.a", rolling=False)
        b, work = pool.miner("isolation.b", rolling=False)
        miners.extend([a, b])
        initial = pool.get("/api/stats")["job"]
        for n in range(24):
            assert b.request("mining.suggest_difficulty", [2e-12 if n % 2 else 3e-12])["result"] is True
            work = b.wait_job(job_id=int(work[0], 16) + 1)
        assert a.request("mining.ping", [])["result"] is True
        assert len(a.jobs) == 1, len(a.jobs)
        current = pool.get("/api/stats")["job"]
        assert current["jobId"] == initial["jobId"] and current["retainedJobs"] == initial["retainedJobs"]
        fields, original_hash, _, _ = a.solve(original, extra_seed=1, want_block=False)
        assert a.request("mining.submit", fields)["result"] is True
        evidence.check("difficulty_changes_are_local_and_do_not_evict_another_miners_work")

        old_ids, coinbases = [], set()
        work = original
        for n in range(1, 201):
            fields, _, _, _ = a.solve(work, extra_seed=n + 1, want_block=False)
            assert a.request("mining.submit", fields)["result"] is True
            if (n + 1) % 64 == 0:
                old_ids.append(work[0])
                old_fields = fields
                work = a.wait_job(job_id=int(work[0], 16) + 1)
                assert work[8] is True and a.ex1
                assert work[2] not in coinbases
                coinbases.add(work[2])
                assert a.request("mining.submit", old_fields)["error"][0] == 21
        assert len(old_ids) == 3
        assert a.request("mining.submit", fields)["error"][0] == 22
        assert a.request("mining.ping", [])["result"] is True
        assert pool.get("/api/stats")["totals"]["accepted"] == 201
        evidence.check("three_cache_rotations_keep_connection_and_reject_old_work_and_duplicates")
        replay, rotated_hash, _, _ = a.solve(work, extra_seed=1, want_block=False)
        assert rotated_hash != original_hash
        assert a.request("mining.submit", replay)["result"] is True
        assert a.request("mining.submit", replay)["error"][0] == 22
        rows = [s for s in pool.get("/api/shares") if s["hash"] == rotated_hash]
        assert len(rows) == 1
        evidence.check("reusing_extranonce2_after_rotation_hashes_new_work_and_cannot_recount_old_hash")
        fields, block_hash, _, _ = a.solve(work, extra_seed=300)
        assert a.request("mining.submit", fields)["result"] is True
        until(lambda: core.rpc("getbestblockhash") == block_hash, description="rotated coinbase accepted by Core")
        evidence.check("real_core_accepts_block_after_work_rotation")
        for m in miners:
            m.close()
        miners.clear()
        pool.close()
        pool = None
        core.drain_longpolls()

        config = core.config()
        config["stratum"]["send_queue_capacity"] = 4
        pool = Pool(args.pool, evidence.directory / "backpressure", config, duration=60)
        with socket.create_connection(("127.0.0.1", config["stratum"]["listen_port"]), timeout=5) as stream:
            stream.settimeout(5)
            stream.sendall(b"".join(json.dumps({"id": n, "method": "mining.ping", "params": []}).encode() + b"\n" for n in range(128)))
            with stream.makefile("rb") as reader:
                for n in range(128):
                    result = json.loads(reader.readline())
                    assert result["id"] == n and result["result"] is True
                requests = [
                    {"id": 128, "method": "mining.subscribe", "params": ["RecoveryPipeline/1.0"]},
                    {"id": 129, "method": "mining.authorize", "params": ["pipeline.worker", "x"]},
                    *({"id": n, "method": "mining.ping", "params": []} for n in range(130, 138)),
                ]
                stream.sendall(b"".join(json.dumps(request).encode() + b"\n" for request in requests))
                authorized = notified = False
                response_ids = []
                while len(response_ids) < len(requests) or not notified:
                    result = json.loads(reader.readline())
                    if result.get("id") is not None:
                        response_ids.append(result["id"])
                        if result["id"] == 129:
                            authorized = result["result"] is True
                    else:
                        assert authorized, result
                        notified = notified or result.get("method") == "mining.notify"
                assert response_ids == list(range(128, 138))
        evidence.check("queue_capacity_four_preserves_128_pipelined_responses")
        evidence.check("pipelined_authorization_response_precedes_job_and_preserves_response_order")
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        for m in miners:
            m.close()
        if pool:
            pool.close()
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    raise SystemExit(0 if run(parser.parse_args()) else 1)
