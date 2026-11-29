"""Real-Core peer JSON merge, TCP samples and multi-message discovery regression."""
from __future__ import annotations

import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from integration import Core, Pool
from matrix_support import Evidence
from p2p_harness import PeerServer, addr_payload
from p2p_matrix import rejects
from regtest import until


def run(args):
    evidence = Evidence("p2p-management", args.pool)
    core = pool = seed = first = second = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        first, second = PeerServer(), PeerServer()
        now = int(time.time())
        records = [("127.0.0.1", peer.listener.getsockname()[1], now, 1033) for peer in (first, second)]
        seed = PeerServer(addresses=addr_payload(records, True), address_prelude=addr_payload(records[:1], True))
        config = core.config()
        config["p2p"].update(enabled=True, auto_enabled=True, target_peers=2,
                             regtest_discovery=True, discovery_seeds=[seed.endpoint])
        configured = f"127.0.0.1:{core.p2p_port}"
        config["bitcoind"]["p2p_fast_peer"] = configured
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=90, console_control=True)
        until(lambda: pool.manage("auto")["candidatePeers"] == 2, description="full getaddr after self announcement")
        until(lambda: sum(p["isAuto"] and p["isActive"] for p in pool.manage("peers")) == 2,
              description="both learned candidates connected")
        assert seed.getaddr_count >= 1
        evidence.check("discovery_keeps_reading_after_one_address_self_announcement")

        pool.manage("peers", "POST", {"peer": first.endpoint})
        fixed = next(p for p in pool.manage("peers") if p["peer"] == first.endpoint)
        pool.manage("peers/import", "POST", [first.endpoint, first.endpoint, configured])
        after = next(p for p in pool.manage("peers") if p["peer"] == first.endpoint)
        assert after["fixedSinceMs"] == fixed["fixedSinceMs"] and after["isManaged"]
        assert not next(p for p in pool.manage("peers") if p["isConfigured"])["isManaged"]
        pool.manage("peers/import", "POST", [second.endpoint, second.endpoint])
        exported = pool.manage("peers/export")
        assert set(exported) == {first.endpoint, second.endpoint} and len(exported) == 2
        path = evidence.directory / "exported-peers.json"
        path.write_text(json.dumps(exported), encoding="utf-8")
        pool.manage("peers/import", "POST", json.loads(path.read_text(encoding="utf-8")))
        pool.manage("peers/import", "POST", [])
        assert pool.manage("peers/export") == exported
        evidence.check("json_export_round_trip_merges_duplicates_and_preserves_omitted_fixed_peers_and_history")

        pool.manage("peers?peer=" + second.endpoint, "DELETE")
        assert pool.manage("auto")["blacklistedPeers"] == 1
        pool.manage("peers/import", "POST", [second.endpoint])
        assert pool.manage("peers/export") == [first.endpoint]
        assert pool.manage("auto")["blacklistedPeers"] == 1
        pool.manage("peers", "POST", {"peer": second.endpoint})
        assert pool.manage("auto")["blacklistedPeers"] == 0
        rejects(lambda: pool.manage("peers/import", "POST", ["localhost:18444", "http://invalid/path"]))
        assert set(pool.manage("peers/export")) == set(exported)
        evidence.check("import_skips_blacklist_manual_add_restores_and_malformed_batch_is_atomic")

        def probed_peers():
            rows = pool.manage("peers")
            return len(rows) == 3 and all(p["pingSamples"] == 5 for p in rows)

        until(probed_peers, description="automatic five TCP samples including re-added peer")
        result = pool.manage("peers/probe", "POST", {"peer": first.endpoint})
        row = next(p for p in pool.manage("peers") if p["peer"] == first.endpoint)
        assert row["tcpPingMs"] == result["tcpPingMs"] and row["pingSamples"] == 5
        assert row["tcpPingMs"] >= 0 and row["connectionCount"] == 1 and row["reconnectCount"] == 0
        assert all(p["fastRank"] == 0 for p in pool.manage("peers"))
        evidence.check("automatic_and_manual_five_probe_minimum_updates_metrics_without_fake_reconnects_or_ranks")

        overview = pool.manage("overview")
        assert len(overview["peers"]) == 3 and overview["auto"]["candidatePeers"] == 2
        assert "activity" in overview and overview["auto"]["discovery"]["candidatesAdded"] == 2
        page = pool.manage("auto/candidates?q=127.0.0.1&offset=1&limit=1")
        assert page["total"] == 2 and len(page["items"]) == 1 and page["items"][0]["state"] == "fixed"
        rejects(lambda: pool.manage("auto/candidates?limit=101"))
        pool.manage("peers", "POST", {"peer": first.endpoint})
        assert next(p for p in pool.manage("peers") if p["peer"] == first.endpoint)["fixedSinceMs"] == fixed["fixedSinceMs"]
        pool.manage("peers", "DELETE", {"peer": second.endpoint})
        page = pool.manage("auto/blacklist?limit=1")
        assert page["total"] == 1 and page["items"][0]["peer"] == second.endpoint
        assert page["items"][0]["reason"] == "removed" and page["items"][0]["blockedMs"] > 0
        assert pool.manage("peers/import?summary=1", "POST", [first.endpoint, first.endpoint, second.endpoint]) == {
            "added": 0, "skippedDuplicate": 1, "skippedExisting": 1, "skippedBlocked": 1,
        }
        rejects(lambda: pool.manage("auto/blacklist?peer=", "DELETE"))
        assert pool.manage("auto/blacklist")["total"] == 1
        assert pool.manage("auto/blacklist?peer=" + second.endpoint, "DELETE")["removed"]
        assert pool.manage("auto/blacklist")["total"] == 0
        evidence.check("overview_candidate_paging_counted_import_and_individual_blacklist_recovery")

        with ThreadPoolExecutor(max_workers=2) as workers:
            pending = [workers.submit(pool.manage, "auto", "PUT", patch)
                       for patch in ({"targetPeers": 3}, {"fixedInactiveHours": 6})]
            for request in pending:
                request.result()
        settings = pool.manage("auto")["settings"]
        assert settings["targetPeers"] == 3 and settings["fixedInactiveHours"] == 6
        evidence.check("concurrent_partial_settings_updates_survive")

        seed.fault = "discovery_stall"
        initial = seed.getaddr_count
        assert pool.manage("auto/discovery", "POST")["state"] in ("queued", "running")
        assert pool.manage("auto/discovery", "POST")["state"] in ("queued", "running")
        until(lambda: seed.getaddr_count > initial, timeout=25, description="queued discovery wakes")
        running = pool.manage("auto/discovery", "POST")
        assert running["state"] == "running"
        pool.manage("auto", "PUT", {"enabled": False})
        until(lambda: not seed.streams, timeout=3, description="disabling closes discovery socket")
        disabled = pool.manage("auto")["discovery"]
        assert disabled["state"] == "disabled" and disabled["completedMs"] == running["completedMs"]
        rejects(lambda: pool.manage("auto/discovery", "POST"))
        assert seed.getaddr_count == initial + 1
        evidence.check("discovery_coalesces_requests_and_disable_discards_in_flight_scan")
        pool.stop()
        return evidence.finish()
    except Exception as error:
        return evidence.finish(error)
    finally:
        if pool: pool.close()
        for peer in (seed, first, second):
            if peer: peer.close()
        if core: core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    raise SystemExit(0 if run(parser.parse_args()) else 1)
