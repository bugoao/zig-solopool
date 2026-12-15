"""Recover version-1 snapshots and pending blocks containing private worker labels."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from integration import Core, Pool, ROOT, until
from matrix_support import Evidence
from protocol_harness import RpcProxy


def run(args):
    evidence = Evidence("state-compat", args.pool)
    core = proxy = pool = miner = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        proxy = RpcProxy(core.rpc)
        proxy.reject_submissions.set()
        config = core.config()
        config["bitcoind"]["rpc_url"] = f"http://127.0.0.1:{proxy.port}"
        config["runtime"] = {"stats_interval_secs": 86400}
        directory = evidence.directory / "pool"
        pool = Pool(args.pool, directory, config, duration=60, console_control=True)
        private_name = core.payout + ".legacy-worker"
        miner, job = pool.miner(private_name)
        fields, found_hash, _, _ = miner.solve(job)
        assert miner.request("mining.submit", fields)["result"] is True
        pending = directory / "data/pending-blocks" / (found_hash + ".json")
        until(lambda: pending.exists(), description="candidate persisted during submission outage")
        miner.close(); miner = None
        pool.stop()
        pool.close(); pool = None

        path = directory / "data/stats.json"
        saved = json.loads(path.read_text(encoding="utf-8"))
        assert saved["version"] == 2 and saved["totals"]["blocks_accepted"] == 0
        # Convert the compact snapshot into an actual version-1 fixture.
        saved["version"] = 1
        saved["workers"] = []
        def legacy_label(text):
            encoded = text.encode()
            return {"data": list(encoded) + [0] * (256 - len(encoded)), "len": len(encoded)}

        saved["blocks"] = [dict(hash=list(bytes.fromhex(block["hash"])[::-1]), height=block["height"],
                                time=block["timestampMs"], result=legacy_label(block["result"]),
                                accepted=block["accepted"], worker=legacy_label(private_name))
                           for block in saved["blocks"]]
        path.write_text(json.dumps(saved), encoding="utf-8")
        candidate = json.loads(pending.read_text(encoding="utf-8"))
        candidate.pop("identity", None)
        candidate["worker"] = private_name
        pending.write_text(json.dumps(candidate), encoding="utf-8")
        evidence.check("legacy_version_1_worker_label_formats_prepared_from_a_valid_candidate")

        proxy.reject_submissions.clear()
        pool = Pool(args.pool, directory, config, duration=60, console_control=True)
        until(lambda: pool.get("/api/stats")["totals"]["blocks_accepted"] == 1,
              description="legacy pending candidate accepted after restart")
        assert core.rpc("getbestblockhash") == found_hash
        until(lambda: not list(pending.parent.glob("*.json*")), description="legacy pending file cleanup")
        assert pool.get("/api/stats")["totals"]["blocks_found"] == 1
        evidence.check("legacy_pending_block_is_recovered_accepted_once_and_removed")
        for endpoint in ("/api/workers?all=1", "/api/shares", "/api/blocks", "/api/info", "/api/pool"):
            payload = pool.get(endpoint)
            assert private_name not in json.dumps(payload) and core.payout not in json.dumps(payload)
        block = next(row for row in pool.get("/api/blocks") if row["hash"] == found_hash)
        assert block["userAgent"] == "" and block["extranonce1"] == ""
        assert all(not row["active"] for row in pool.get("/api/workers?all=1"))
        evidence.check("legacy_statistics_remain_private_without_username_identity_fallback")
        # The normal snapshot interval is 24 hours. Confirmation must already be durable.
        saved = json.loads(path.read_text(encoding="utf-8"))
        assert saved["totals"]["blocks_accepted"] == 1, saved["totals"]

        def historical(row):
            return {k: v for k, v in row.items() if k not in ("chain_status", "confirmations")}

        assert saved["blocks"] == [historical(block)]
        evidence.check("pending_cleanup_preserves_confirmation_before_periodic_save_or_shutdown")
        pool.stop()
        pool.close(); pool = None

        # Simulate interruption between saving the confirmation and unlinking the candidate.
        pending.write_text(json.dumps(candidate), encoding="utf-8")
        replies = []

        def replay(*params):
            replies.append(core.rpc("submitblock", *params))
            return replies[-1]

        proxy.submit_result = replay
        pool = Pool(args.pool, directory, config, duration=60, console_control=True)
        until(lambda: not pending.exists(), description="replayed pending file cleanup")
        assert replies == ["duplicate"], replies
        totals = pool.get("/api/stats")["totals"]
        assert totals["blocks_found"] == totals["blocks_accepted"] == 1, totals
        assert [historical(row) for row in pool.get("/api/blocks")] == [historical(block)]
        saved = json.loads(path.read_text(encoding="utf-8"))
        assert saved["totals"]["blocks_accepted"] == 1 and saved["blocks"] == [historical(block)]
        evidence.check("replayed_accepted_candidate_returns_duplicate_and_keeps_one_confirmation")

        def chain_state(status, confirmations):
            row, = pool.get("/api/blocks")
            assert historical(row) == historical(block) and row["accepted"], row
            return row["chain_status"] == status and row["confirmations"] == confirmations

        until(lambda: chain_state("active_chain", 1), description="recovered block on active chain")
        core.rpc("invalidateblock", found_hash)
        until(lambda: chain_state("orphaned", -1), description="orphaned block after reorg")
        core.rpc("reconsiderblock", found_hash)
        until(lambda: chain_state("active_chain", 1), description="reconsidered block back on chain")
        assert pool.get("/api/stats")["totals"]["blocks_accepted"] == 1
        evidence.check("active_chain_status_follows_reorg_without_changing_submission_history")
        pool.stop()
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        if miner:
            miner.close()
        if pool:
            pool.close()
        if proxy:
            proxy.close()
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    parser.add_argument("--bitcoind", type=Path, required=True)
    options = parser.parse_args()
    options.pool, options.bitcoind = options.pool.resolve(), options.bitcoind.resolve()
    raise SystemExit(0 if run(options) else 1)
