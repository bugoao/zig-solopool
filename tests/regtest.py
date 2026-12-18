"""Independent Stratum miner + real Bitcoin Core acceptance regression (stdlib only)."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, closing
import http.cookiejar
import json
import os
import re
import socket
from pathlib import Path
from queue import Empty, Queue
import statistics
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request

from integration import ROOT, Core, Miner, Pool, available_port, sha256d, until
from matrix_support import Evidence
from protocol_harness import LocalPeer, RpcProxy, witness_coinbase


def witness_commitment(block):
    leaves = [bytes(32)] + [bytes.fromhex(tx["hash"])[::-1] for tx in block["tx"][1:]]
    while len(leaves) > 1:
        if len(leaves) % 2:
            leaves.append(leaves[-1])
        leaves = [sha256d(leaves[i] + leaves[i + 1]) for i in range(0, len(leaves), 2)]
    return "6a24aa21a9ed" + sha256d(leaves[0] + bytes(32)).hex()


def check_submit_rejection(miner, rpc, proxy, public, data_dir, checked):
    tip = rpc("getbestblockhash")
    stats = public("/api/stats")
    job = miner.wait_job(previous_hash=tip, job_id=stats["job"]["jobId"])
    fields, block_hash, _, header = miner.solve(job, extra_seed=23)
    pending_path = data_dir / "pending-blocks" / f"{block_hash}.json"
    failed_path = data_dir / "failed-blocks" / pending_path.name
    pending_tmp = pending_path.with_suffix(".json.tmp")
    rejection = "bad-cb-amount"
    submissions, results = Queue(), Queue()
    results.put("inconclusive")

    def submit_result(block):
        submissions.put(block)
        try:
            return results.get(timeout=5)
        except Empty as error:
            raise RuntimeError("Timed out waiting for the scripted submitblock result") from error

    proxy.submit_result = submit_result
    try:
        response = miner.request("mining.submit", fields)
        assert response["result"] is True, response
        first = submissions.get(timeout=5)
        retry = submissions.get(timeout=5)
        # The retry is waiting for a reply, so this file must come from attempt one.
        pending = json.loads(pending_path.read_text(encoding="utf-8"))
        assert pending["attempts"] == 1 and pending["block"] == first == retry
        assert bytes.fromhex(retry)[:80] == header and not failed_path.exists()
        checked("submit_inconclusive_persists_candidate_and_retries_same_block", {"hash": block_hash})

        results.put(rejection)
        until(lambda: failed_path.is_file() and not pending_path.exists() and not pending_tmp.exists(),
              description="rejected candidate moved from pending to failed blocks")
        failed = json.loads(failed_path.read_text(encoding="utf-8"))
        assert failed["attempts"] == 2 and failed["block"] == retry
        block = next(row for row in public("/api/blocks") if row["hash"] == block_hash)
        assert block["result"] == rejection and block["accepted"] is False, block
        totals = public("/api/stats")["totals"]
        assert totals["blocks_found"] == stats["totals"]["blocks_found"] + 1, totals
        assert totals["blocks_accepted"] == stats["totals"]["blocks_accepted"], totals
        assert rpc("getbestblockhash") == tip
        checked("submit_final_rejection_archives_candidate_without_counting_acceptance",
                {"hash": block_hash, "result": rejection, "attempts": failed["attempts"],
                 "blocksAccepted": totals["blocks_accepted"]})
    finally:
        proxy.submit_result = None
        results.put(rejection)


def assert_public_identity(value, payout, worker):
    if isinstance(value, dict):
        assert not {"name", "worker", "sessionId", "peer", "ip"}.intersection(value), value
        for item in value.values():
            assert_public_identity(item, payout, worker)
    elif isinstance(value, list):
        for item in value:
            assert_public_identity(item, payout, worker)
    elif isinstance(value, str):
        assert payout not in value and worker not in value, value


def check_dashboard(base, public, checked):
    assert public("/readyz")["ready"] is True
    public_config = public("/api/config")
    assert "payoutAddress" not in public_config
    assert "stratumPort" not in public_config and "stratumPublicUrl" not in public_config
    assert "private-pool.example.invalid" not in json.dumps(public_config)
    assert public_config["managementPath"] == "/p2p-fast-peers"
    public_stats = public("/api/stats")
    assert "payoutAddress" not in public_stats
    with urllib.request.urlopen(base, timeout=10) as response:
        dashboard_html = response.read().decode()
        assert "Zig SoloPool" in dashboard_html
        assert "Stratum 端点" not in dashboard_html and 'id="endpoint"' not in dashboard_html
        assert "P2P 新区块动态" in dashboard_html and 'id="management-link"' in dashboard_html
    activity = public("/api/p2p/activity")
    assert all(event["peer"] is None for event in activity["events"])
    checked("dashboard_privacy_and_p2p_activity_entry")


def check_management(base, management_uuid, checked):
    try:
        urllib.request.urlopen(base + "/api/p2p-fast/peers", timeout=10)
        raise AssertionError("Unauthenticated management API access accepted")
    except urllib.error.HTTPError as error:
        assert error.code == 401
    try:
        urllib.request.urlopen(base + "/" + management_uuid, timeout=10)
        raise AssertionError("Legacy UUID management entry accepted")
    except urllib.error.HTTPError as error:
        assert error.code == 404
    browser = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
    with browser.open(base + "/p2p-fast-peers", timeout=10) as response:
        login_html = response.read().decode()
        assert 'id="uuid"' in login_html
        assert 'const token = ""' in login_html
    auth_request = urllib.request.Request(
        base + "/api/p2p-fast/authenticate",
        data=json.dumps({"uuid": management_uuid}).encode(),
        headers={"Content-Type": "application/json", "Origin": base},
        method="POST",
    )

    csrf = None

    def login():
        nonlocal csrf
        with browser.open(auth_request, timeout=10) as response:
            authentication = json.load(response)
            assert authentication["authenticated"] is True
            csrf = authentication["csrfToken"]

    login()
    with browser.open(base + "/p2p-fast-peers", timeout=10) as response:
        admin_html = response.read().decode()
        assert 'const token = "' + csrf + '"' in admin_html

    def manage(path, method="GET", payload=None, with_csrf=True):
        headers = {"Content-Type": "application/json", "Origin": base}
        if with_csrf:
            headers["X-P2P-CSRF-Token"] = csrf
        req = urllib.request.Request(base + "/api/p2p-fast/" + path, data=None if payload is None else json.dumps(payload).encode(), headers=headers, method=method)
        with browser.open(req, timeout=15) as response:
            return json.load(response)

    try:
        manage("auto/blacklist", "DELETE", with_csrf=False)
        raise AssertionError("Missing CSRF token accepted")
    except urllib.error.HTTPError as error:
        assert error.code == 403
    checked("management_page_authentication_and_csrf")
    return manage, login


def capped_share_target(miner, job):
    bits = int(job[6], 16)
    shift = 8 * ((bits >> 24) - 3)
    mantissa = bits & 0x7fffff
    network = mantissa << shift if shift >= 0 else mantissa >> -shift
    numerator, denominator = miner.difficulty.as_integer_ratio()
    share = (0xffff << 208) * denominator // numerator
    # The wire value must include every valid block without making ordinary
    # difficulty materially easier (allow up to two parts per million).
    assert network <= share <= network * 1_000_002 // 1_000_000, (miner.difficulty, network, share)
    return share


def below_difficulty_share(miner, job, seed):
    target = capped_share_target(miner, job)
    # A non-block can still meet the slightly easier assigned difficulty.
    for offset in range(16):
        fields, digest, _, _ = miner.solve(job, extra_seed=seed + offset, want_block=False)
        if int(digest, 16) > target:
            return fields
    raise AssertionError("Unable to find a low-difficulty share")


def check_retarget(pool, proxy, checked):
    retarget, initial_job = pool.miner("retarget.worker", timeout=90)
    with closing(retarget):
        initial_count = proxy.regular_gbt_calls
        old_share, old_hash, _, _ = retarget.solve(initial_job, extra_seed=30, want_block=False)
        assert retarget.request("mining.suggest_difficulty", [1e12])["result"] is True
        harder_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(initial_job[0], 16) + 1)
        capped = retarget.difficulty
        low_share = below_difficulty_share(retarget, harder_job, 31)
        assert retarget.request("mining.submit", old_share)["result"] is True
        assert retarget.request("mining.submit", low_share)["error"][0] == 23
        silent_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(harder_job[0], 16) + 1)
        assert 0 < retarget.difficulty < capped
        first_silent_difficulty = retarget.difficulty
        zero_share_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(silent_job[0], 16) + 1)
        assert retarget.difficulty == first_silent_difficulty * 0.5
        assert retarget.request("mining.suggest_difficulty", [1e-12])["result"] is True
        easier_job = retarget.wait_job(previous_hash=Miner.previous_hash(initial_job), job_id=int(zero_share_job[0], 16) + 1)
        assert retarget.difficulty == 1e-12
        duplicate_share, duplicate_hash, _, _ = retarget.solve(easier_job, extra_seed=30, want_block=False)
        assert duplicate_hash == old_hash
        assert retarget.request("mining.submit", duplicate_share)["error"][0] == 22
        weighted = [s for s in pool.get("/api/shares") if s["extranonce1"] == retarget.ex1.hex() and s["hash"] == old_hash]
        assert weighted[0]["assignedDifficulty"] == 1e-12
        assert proxy.regular_gbt_calls == initial_count
        checked("vardiff_silent_retarget_old_target_weight_and_hash_dedup_without_gbt")


def check_mining(pool, core, miner, benchmark_shares, evidence):
    rpc, wallet, payout = core.rpc, core.wallet, core.payout
    public, checked = pool.get, evidence.check
    job = miner.wait_job(previous_hash=rpc("getbestblockhash"), job_id=public("/api/stats")["job"]["jobId"])
    fields, found_hash, _, _ = miner.solve(job, version_bits=0x2000)
    for index, value, code in [(2, "00", 20), (3, "gggggggg", 20), (3, "00000000", 20), (3, f"{int(time.time()) + 7300:08x}", 20), (4, "0000000", 20), (5, "80000000", 20), (0, "foreign.worker", 24), (1, "ffffffffffffffff", 21)]:
        invalid = list(fields)
        invalid[index] = value
        result = miner.request("mining.submit", invalid)
        assert result["error"][0] == code, (index, value, result)
    with closing(Miner(pool.config["stratum"]["listen_port"], "unauthorized.worker")) as unauthenticated:
        assert unauthenticated.request("mining.submit", fields)["error"][0] == 25
        unauthenticated.request("mining.subscribe", [])
        assert unauthenticated.request("mining.submit", fields)["error"][0] == 24
    checked("stratum_ntime_hex_lengths_version_mask_worker_and_authorization_matrix")

    durations = []
    for seed in range(benchmark_shares):
        sample, _, _, _ = miner.solve(job, extra_seed=100 + seed, want_block=False)
        start = time.perf_counter()
        result = miner.request("mining.submit", sample)
        durations.append((time.perf_counter() - start) * 1000)
        assert result["result"] is True, result
    if durations:
        evidence.result["share_latency_sample"] = {"shares": len(durations), "p50_ms": round(statistics.median(durations), 4), "p95_ms": round(sorted(durations)[int((len(durations) - 1) * 0.95)], 4), "scope": "one independent client, loopback Stratum request/response; mining work excluded"}
        checked("independent_non_block_share_latency_sample", evidence.result["share_latency_sample"])
    response = miner.request("mining.submit", fields)
    assert response["result"] is True, response
    until(lambda: rpc("getbestblockhash") == found_hash, description="Core acceptance of Stratum solution")
    block = rpc("getblock", found_hash, 2)
    assert block["height"] == 102
    assert block["tx"][0]["vout"][0]["scriptPubKey"]["address"] == payout
    assert block["tx"][0]["vout"][0]["value"] == 50.0
    assert block["tx"][0]["vin"][0]["txinwitness"] == ["00" * 32]
    commitment = witness_commitment(block)
    assert block["tx"][0]["vout"][-1]["scriptPubKey"]["hex"] == commitment
    checked("stratum_empty_block_accepted_fixed_payout_and_witness", {"hash": found_hash, "height": block["height"], "payout": payout, "commitment": commitment, "version": block["versionHex"]})

    for path in ("/api/workers", "/api/workers?all=1", "/api/shares", "/api/blocks", "/api/info", "/api/pool",
                 "/api/client/" + payout, "/api/client/" + payout + "/" + miner.name):
        assert_public_identity(public(path), payout, miner.name)
    for path in ("/api/workers", "/api/shares", "/api/blocks"):
        rows = public(path)
        matching = [row for row in rows if row["extranonce1"] == miner.ex1.hex()]
        assert matching and all(row["userAgent"] == "IndependentPython/1.0" for row in matching), rows
    checked("public_miner_identity_is_ua_and_en1_without_btc_address_or_session")

    duplicate = miner.request("mining.submit", fields)
    assert duplicate["error"][0] == 22, duplicate
    checked("duplicate_share_rejected")
    malformed = list(fields)
    malformed[2] = "xx"
    result = miner.request("mining.submit", malformed)
    assert result["error"][0] == 20, result
    checked("malformed_extranonce_rejected")

    second, _ = pool.miner("different.worker", timeout=90)
    with closing(second):
        assert second.ex1 != miner.ex1
        foreign = list(fields)
        foreign[0] = second.name
        result = second.request("mining.submit", foreign)
        assert result["error"][0] == 21, result
        checked("connection_assignment_and_extranonce_isolation")

    txids = []
    for amount in [1.25, 2.5, 3.75]:
        destination = wallet("getnewaddress", "mempool", "bech32")
        txids.append(wallet("sendtoaddress", destination, amount))
    assert len(rpc("getrawmempool")) >= 3
    current_tip = rpc("getbestblockhash")
    job = miner.wait_job(previous_hash=current_tip, minimum_branches=2)
    fields, found_hash, _, _ = miner.solve(job, version_bits=0x4000, extra_seed=2)
    response = miner.request("mining.submit", fields)
    assert response["result"] is True, response
    until(lambda: rpc("getbestblockhash") == found_hash, description="Core acceptance of transaction block")
    block = rpc("getblock", found_hash, 2)
    assert set(txids).issubset({tx["txid"] for tx in block["tx"]})
    assert any(tx["txid"] != tx["hash"] for tx in block["tx"][1:])
    assert block["tx"][0]["vout"][0]["scriptPubKey"]["address"] == payout
    assert block["tx"][0]["vout"][0]["value"] > 50
    commitment = witness_commitment(block)
    assert block["tx"][0]["vout"][-1]["scriptPubKey"]["hex"] == commitment
    checked("stratum_multi_transaction_segwit_block_and_fees", {"hash": found_hash, "height": block["height"], "transactions": len(block["tx"]), "payout": payout, "value": block["tx"][0]["vout"][0]["value"], "commitment": commitment})
    return fields


def check_fast_job_submission(pool, core, peer, checked):
    rpc = core.rpc
    tip = rpc("getbestblockhash")
    tip_height = rpc("getblockcount")

    def authoritative_job():
        job = pool.get("/api/stats")["job"]
        return job if not job["fast"] and job["height"] == tip_height + 1 else None

    authority = until(authoritative_job, description="Core template for the fast candidate's parent")
    miner, _ = pool.miner("fast-job.worker")
    with closing(miner):
        parent_job = miner.wait_job(previous_hash=tip, job_id=authority["jobId"])
        _, parent_hash, parent_coinbase, parent_header = miner.solve(parent_job, extra_seed=41)
        peer.send("headers", b"\x01" + parent_header + b"\x00")

        fast_job = miner.wait_job(previous_hash=parent_hash)
        assert fast_job[8] is True and not fast_job[4], fast_job
        active = pool.get("/api/stats")["job"]
        assert active["fast"] and active["jobId"] == int(fast_job[0], 16), active

        share, share_hash, _, _ = miner.solve(fast_job, extra_seed=42, want_block=False)
        response = miner.request("mining.submit", share)
        assert response["result"] is True and response["error"] is None, response

        solution, child_hash, child_coinbase, child_header = miner.solve(fast_job, extra_seed=43)
        response = miner.request("mining.submit", solution)
        assert response["result"] is True and response["error"] is None, response
        pending = pool.data_dir / "pending-blocks" / f"{child_hash}.json"
        failed = pool.data_dir / "failed-blocks" / pending.name
        # The initial durable copy may precede Core's first response.
        until(lambda: pending.is_file() and json.loads(pending.read_text(encoding="utf-8"))["attempts"] >= 1,
              timeout=5, description="P2P fast-job child queued while Core lacks the parent")
        saved = json.loads(pending.read_text(encoding="utf-8"))
        assert saved["attempts"] >= 1 and saved["height"] == tip_height + 2, saved
        assert bytes.fromhex(saved["block"]) == child_header + b"\x01" + child_coinbase
        queued = next(row for row in pool.get("/api/blocks") if row["hash"] == child_hash)
        assert queued["accepted"] is False and queued["result"] in {"prev-blk-not-found", "inconclusive"}, queued
        assert rpc("getbestblockhash") == tip and not failed.exists()

        # Submit only the parent here. The pool must retry the child itself.
        parent = parent_header + b"\x01" + witness_coinbase(parent_coinbase)
        assert rpc("submitblock", parent.hex()) is None
        until(lambda: rpc("getbestblockhash") == child_hash and not pending.exists(),
              description="Core accepts the retried P2P fast-job child")
        assert not failed.exists()
        block = rpc("getblock", child_hash, 2)
        assert block["previousblockhash"] == parent_hash and len(block["tx"]) == 1, block
        assert block["tx"][0]["vout"][0]["scriptPubKey"]["address"] == core.payout
        checked("p2p_fast_clean_job_accepts_share_and_retries_child_after_parent",
                {"parentHash": parent_hash, "childHash": child_hash, "shareHash": share_hash,
                 "height": block["height"], "attemptsBeforeParent": saved["attempts"],
                 "resultBeforeParent": queued["result"]})
    return child_hash


def check_peer_notifications(pool, core, miner, manage, peer_id, proxy, checked):
    rpc, payout, public = core.rpc, core.payout, pool.get
    announced_hash = rpc("generatetoaddress", 1, payout)[0]
    events = until(lambda: [e for e in public("/api/p2p/activity")["events"] if e["hash"] == announced_hash and e["confirmed"]], description="real P2P announcement and Core confirmation")
    event = events[0]
    assert event["peer"] is None and re.fullmatch(r"[0-9a-f]{12}", event["peerId"])
    assert event["height"] == rpc("getblockcount") and event["timestampMs"] > 0
    assert event["peerId"] == peer_id
    private_events = manage("activity")
    assert any(e["hash"] == announced_hash and e["peer"] == f"127.0.0.1:{core.p2p_port}" for e in private_events)
    assert "127.0.0.1" not in json.dumps(public("/api/p2p/activity"))
    checked("real_p2p_new_block_activity_redacts_loopback_endpoint", {"hash": announced_hash, "peerId": event["peerId"], "height": event["height"]})
    notifications = until(lambda: public("/api/stats")["zmqNotifications"], description="real Core hashblock notification")
    checked("real_core_zmtp_hashblock_notification", {"notifications": notifications})
    with closing(LocalPeer()) as fake_peer:
        manage("peers", "POST", {"peer": fake_peer.endpoint})
        until(lambda: fake_peer.ready.is_set(), description="scripted peer handshake")
        tip = rpc("getbestblockhash")
        current = miner.wait_job(previous_hash=tip, job_id=public("/api/stats")["job"]["jobId"])
        assert len(current[4]) == 0
        _, invalid_hash, _, invalid_header = miner.solve(current, extra_seed=10, want_block=False)
        _, fast_hash, cb, fast_header = miner.solve(current, extra_seed=11)
        fake_peer.send("headers", b"\x01" + invalid_header + b"\x00")
        header_received_at = time.perf_counter()
        header_remainder = fake_peer.send_prefix("headers", b"\x01" + fast_header + b"\x00", 81)
        fast_job = miner.wait_job(previous_hash=fast_hash)
        fast_job_latency_ms = (time.perf_counter() - header_received_at) * 1000
        assert fast_job[8] is True and not fast_job[4], fast_job
        assert public("/api/stats")["job"]["fast"]
        fake_peer.send_remainder(header_remainder)
        fast_events = [e for e in public("/api/p2p/activity")["events"] if e["hash"] == fast_hash]
        assert len(fast_events) == 1 and fast_events[0]["fast"] and not fast_events[0]["confirmed"]
        fake_peer.send("cmpctblock", fast_header + bytes(8) + b"\x00\x01\x00" + witness_coinbase(cb))
        time.sleep(1.1)
        still_fast = public("/api/stats")["job"]
        assert still_fast["fast"] and still_fast["jobId"] == int(fast_job[0], 16), still_fast
        assert rpc("submitblock", (fast_header + b"\x01" + witness_coinbase(cb)).hex()) is None
        until(lambda: rpc("getbestblockhash") == fast_hash, description="Core confirms active P2P fast work")
        def authoritative_job():
            snapshot = public("/api/stats")["job"]
            return snapshot if not snapshot["fast"] else None
        full = until(authoritative_job, description="authoritative GBT replaces confirmed fast work")
        assert full["height"] == rpc("getblockcount") + 1
        events = public("/api/p2p/activity")["events"]
        assert invalid_hash not in [e["hash"] for e in events]
        assert len([e for e in events if e["hash"] == fast_hash and e["confirmed"]]) == 1
        checked("p2p_fast_job_remains_live_until_authoritative_gbt", {"hash": fast_hash, "height": full["height"], "headers_to_stratum_job_ms": round(fast_job_latency_ms, 3)})

        current = miner.wait_job(previous_hash=fast_hash, job_id=public("/api/stats")["job"]["jobId"])
        _, takeover_hash, cb, takeover_header = miner.solve(current, extra_seed=12)
        short_ids = b"\xfd" + struct.pack("<H", 6000) + bytes(6000 * 6)
        compact = takeover_header + bytes(8) + short_ids + b"\x01\x00" + witness_coinbase(cb)
        compact_remainder = fake_peer.send_prefix("cmpctblock", compact, 80)
        compact_header_received_at = time.perf_counter()
        takeover_job = miner.wait_job(previous_hash=takeover_hash)
        compact_header_job_latency_ms = (time.perf_counter() - compact_header_received_at) * 1000
        assert takeover_job[8] is True and not takeover_job[4], takeover_job
        fake_peer.send_remainder(compact_remainder)
        late_share, _, _, _ = miner.solve(takeover_job, extra_seed=44, want_block=False)
        child, child_hash, _, _ = miner.solve(takeover_job, extra_seed=45)
        before_probe = proxy.call_count("getbestblockhash")
        before_gbt = proxy.regular_gbt_calls
        proxy.reject_tip_probe.set()
        try:
            until(lambda: proxy.call_count("getbestblockhash") > before_probe and
                  proxy.regular_gbt_calls > before_gbt,
                  timeout=4, description="probe failure triggers old Core GBT refresh")
        finally:
            proxy.reject_tip_probe.clear()
        until(lambda: "reason=awaiting_fast_parent" in (pool.directory / "pool.log").read_text(errors="replace"),
              timeout=3, description="old GBT suppressed")
        assert public("/api/stats")["job"]["jobId"] == int(takeover_job[0], 16)
        assert rpc("getbestblockhash") == Miner.previous_hash(current)
        proxy.template_transform = lambda gbt: dict(gbt, submitold=False) if gbt["previousblockhash"] == takeover_hash else gbt
        submitted = rpc("submitblock", (takeover_header + b"\x01" + witness_coinbase(cb)).hex())
        assert submitted is None, submitted
        until(lambda: any(e["hash"] == takeover_hash and e["confirmed"] for e in public("/api/p2p/activity")["events"]), description="authoritative GBT takeover")
        until(lambda: not public("/api/stats")["job"]["fast"], description="GBT full job")
        checked("p2p_compact_header_publishes_before_body_drain_and_gbt_takes_over", {"hash": takeover_hash, "header_to_job_ms": round(compact_header_job_latency_ms, 3)})

        full = miner.wait_job(previous_hash=takeover_hash, job_id=int(takeover_job[0], 16) + 1)
        assert full[8] is False, full
        receipt = miner.request("mining.submit", late_share)
        assert receipt["result"] is True and receipt["error"] is None, receipt
        # A same-parent takeover used to expire the fast job after 15 seconds.
        time.sleep(15.1)
        late_share, _, _, _ = miner.solve(takeover_job, extra_seed=46, want_block=False)
        receipt = miner.request("mining.submit", late_share)
        assert receipt["result"] is True and receipt["error"] is None, receipt
        receipt = miner.request("mining.submit", child)
        assert receipt["result"] is True, receipt
        until(lambda: rpc("getbestblockhash") == child_hash, description="in-flight fast block confirmed by Core")
        proxy.template_transform = None
        miner.wait_job(previous_hash=child_hash)
        checked("same_parent_gbt_preserves_fast_shares_and_blocks_past_old_deadline", {"hash": child_hash})

        tip = check_fast_job_submission(pool, core, fake_peer, checked)
        current = miner.wait_job(previous_hash=tip, job_id=public("/api/stats")["job"]["jobId"])
        _, _, cb, malformed_header = miner.solve(current, extra_seed=13)
        malformed_header = bytearray(malformed_header)
        malformed_header[4] ^= 1
        fake_peer.send("cmpctblock", bytes(malformed_header) + bytes(8) + b"\x00\x01\x00" + witness_coinbase(cb)[:-2])
        fake_peer.send("ping", b"12345678")
        assert fake_peer.pong_received.wait(5), "P2P reader did not continue after discarding compact-block body"
        until(lambda: not public("/api/stats")["job"]["fast"], description="GBT takeover after ping")
        assert any(p["peer"] == fake_peer.endpoint and p["state"] == "ready" for p in manage("peers"))
        manage("peers?peer=" + fake_peer.endpoint, "DELETE")
        checked("invalid_parent_header_is_rejected_and_compact_body_is_discarded")


def check_rpc_recovery(pool, core, miner, proxy, stale_fields, checked):
    rpc, public = core.rpc, pool.get
    until(lambda: (miner.request("mining.submit", stale_fields).get("error") or [None])[0] == 21, description="clean job late-share grace expiration")
    strict, strict_job = pool.miner("hard-target.worker", suggested_difficulty=1e12, timeout=90)
    with closing(strict):
        low = below_difficulty_share(strict, strict_job, 20)
        assert strict.request("mining.submit", low)["error"][0] == 23
        solution, strict_hash, _, _ = strict.solve(strict_job, extra_seed=21)
        assert int(strict_hash, 16) <= capped_share_target(strict, strict_job)
        assert strict.request("mining.submit", solution)["result"] is True
        until(lambda: rpc("getbestblockhash") == strict_hash, description="network block at capped difficulty")
        until(lambda: not public("/api/stats")["job"]["fast"] and
              public("/api/stats")["job"]["height"] == rpc("getblockcount") + 1,
              description="authoritative template for the block to be invalidated")
    checked("stale_assignment_low_difficulty_and_network_block_at_capped_share_target")
    rpc("invalidateblock", strict_hash)
    rollback_tip = rpc("getbestblockhash")
    until(lambda: not public("/api/stats")["job"]["fast"] and public("/api/stats")["job"]["height"] == rpc("getblockcount") + 1, description="authoritative reorg rollback")
    miner.wait_job(previous_hash=rollback_tip, job_id=public("/api/stats")["job"]["jobId"])
    rpc("reconsiderblock", strict_hash)
    until(lambda: rpc("getbestblockhash") == strict_hash and not public("/api/stats")["job"]["fast"] and public("/api/stats")["job"]["height"] == rpc("getblockcount") + 1, description="reorg branch restored")
    current = miner.wait_job(previous_hash=strict_hash, job_id=public("/api/stats")["job"]["jobId"])
    checked("real_core_reorg_rollback_and_branch_restoration")

    before_outage = public("/api/stats")["job"]["jobId"]
    proxy.reject_templates.set()
    proxy.disconnect_longpolls()
    until(lambda: not public("/api/stats")["ready"], description="RPC outage readiness")
    try:
        public("/readyz")
        raise AssertionError("Readiness remained successful during RPC outage")
    except urllib.error.HTTPError as error:
        assert error.code == 503
    until(lambda: miner_disconnected(miner), description="RPC grace disconnects the miner")
    proxy.reject_templates.clear()
    until(lambda: public("/api/stats")["ready"] and public("/api/stats")["job"]["jobId"] != before_outage, description="RPC availability and fresh assignments restored")
    recovered, job = pool.miner("rpc-recovered.worker", timeout=90)
    assert job[8] is True and int(job[0], 16) != before_outage, job
    checked("rpc_failure_grace_disconnects_miners_and_recovery_requires_fresh_authorization")
    return recovered


def miner_disconnected(miner):
    miner.socket.settimeout(0.1)
    try:
        while miner.socket.recv(65536):
            pass
        return True
    except socket.timeout:
        return False
    except OSError:
        return True


def queue_pending_block(pool, core, proxy, miner, checked):
    rpc, public = core.rpc, pool.get
    proxy.reject_submissions.set()
    current = miner.wait_job(previous_hash=rpc("getbestblockhash"), job_id=public("/api/stats")["job"]["jobId"])
    pending_fields, pending_hash, _, _ = miner.solve(current, extra_seed=14)
    pending_response = miner.request("mining.submit", pending_fields)
    assert pending_response["result"] is True, pending_response
    pending_path = pool.data_dir / "pending-blocks" / (pending_hash + ".json")
    until(lambda: pending_path.exists(), description="submission outage persistence")
    assert rpc("getbestblockhash") != pending_hash
    checked("submit_outage_candidate_persisted", {"hash": pending_hash})
    until(lambda: bool(proxy.longpoll_connections), description="persistent longpoll connection")
    idle_gbt_count = proxy.regular_gbt_calls
    idle_start = time.monotonic()
    while time.monotonic() - idle_start < 5:
        assert public("/api/stats")["ready"]
        time.sleep(0.1)
    assert proxy.regular_gbt_calls == idle_gbt_count
    checked("idle_pool_has_no_periodic_gbt_requests", {"idle_seconds": 5, "additional_gbt_requests": 0})
    return pending_hash, pending_path


def run(args):
    evidence = Evidence("regtest", args.pool)
    evidence.result["bitcoind"] = str(args.bitcoind)
    checked = evidence.check
    try:
        with ExitStack() as resources:
            version = subprocess.check_output([str(args.bitcoind), "--version"], text=True).splitlines()[0]
            evidence.result["bitcoin_version"] = version
            core = resources.enter_context(closing(Core(evidence.directory, args.bitcoind, zmq_topics=("hashblock",))))
            rpc, payout = core.rpc, core.payout
            proxy = resources.enter_context(closing(RpcProxy(rpc)))
            checked("real_bitcoin_core_started", {"version": version, "height": rpc("getblockcount")})

            config = core.config()
            # Keep routine Core scheduling delays distinct from the later injected outage.
            config["bitcoind"].update(rpc_url=f"http://127.0.0.1:{proxy.port}", failure_grace_ms=5000,
                                     zmq_block_urls=[f"tcp://127.0.0.1:{core.zmq_port}"],
                                     p2p_fast_peer=f"127.0.0.1:{core.p2p_port}")
            config["stratum"].update(extranonce1_size=4, extranonce2_size=8, idle_timeout_secs=180, max_connections=1,
                                     public_url="stratum+tcp://private-pool.example.invalid:3333")
            config["coinbase"].update(message="ZigSolo-regression", segwit_commitment=True)
            config["difficulty"].update(max=1e12, retarget_time_secs=2)
            config["api"]["enabled"] = True
            config["p2p"]["enabled"] = True
            pool = resources.enter_context(closing(Pool(args.pool, evidence.directory, config, duration=110,
                                                        data_dir=evidence.directory / "pool-data")))
            public = pool.get
            miner, job = pool.miner(payout + ".privacy-worker", timeout=90)
            with closing(miner):
                # Legacy max_connections is accepted but must not restrict live connections.
                extra, _ = pool.miner("legacy-limit-ignored.worker", timeout=90)
                with closing(extra):
                    assert extra.ex1 != miner.ex1
                checked("legacy_connection_limit_does_not_restrict_stratum")
                check_dashboard(pool.base, public, checked)
                manage, login = check_management(pool.base, config["api"]["p2p_fast_peer_uuid"], checked)
                peer_rows = until(lambda: [p for p in manage("peers") if p["state"] == "ready"], description="real Core P2P handshake")
                until(lambda: "ZMQ connected" in (pool.directory / "pool.log").read_text(), description="real Core ZMQ handshake")
                assert any("ZigSolo" in p.get("subver", "") for p in rpc("getpeerinfo"))
                checked("real_bitcoin_core_p2p_handshake", {"peer": peer_rows[0]["peer"], "state": peer_rows[0]["state"]})
                assert Miner.previous_hash(job) == rpc("getbestblockhash"), job
                checked("stratum_subscribe_authorize_bip310", {"extranonce1": miner.ex1.hex(), "extranonce2_size": miner.ex2_size, "job": job[0]})
                check_retarget(pool, proxy, checked)
                stale_fields = check_mining(pool, core, miner, args.benchmark_shares, evidence)
                check_peer_notifications(pool, core, miner, manage, peer_rows[0]["peerId"], proxy, checked)
                miner = check_rpc_recovery(pool, core, miner, proxy, stale_fields, checked)
                resources.callback(miner.close)

                # Management mutations must persist independently of configured peers.
                manual = f"127.0.0.1:{available_port()}"
                manage("peers", "POST", {"peer": manual})
                assert manual in manage("peers/export")
                assert manage("peers?peer=" + manual, "DELETE")["removed"] is True
                assert manual not in manage("peers/export")
                assert manage("auto")["blacklistedPeers"] >= 1
                manage("auto/blacklist", "DELETE")
                assert manage("auto")["blacklistedPeers"] == 0
                checked("peer_add_remove_export_blacklist_persistence")
                persistent_peer = f"127.0.0.1:{available_port()}"
                manage("peers", "POST", {"peer": persistent_peer})
                manage("auto", "PUT", {"enabled": False, "targetPeers": 17})
                check_submit_rejection(miner, rpc, proxy, public, pool.data_dir, checked)
                pending_hash, pending_path = queue_pending_block(pool, core, proxy, miner, checked)

            pool.wait(timeout=120)
            checked("graceful_shutdown")
            saved = json.loads((pool.data_dir / "stats.json").read_text())
            assert saved["totals"]["blocks_accepted"] >= 2
            assert saved["totals"]["accepted"] >= 2
            checked("statistics_persisted", saved["totals"])
            # Recover both a committed JSON and its crash-left temporary companion.
            pending_path.with_suffix(".json.tmp").write_bytes(pending_path.read_bytes())
            proxy.reject_submissions.clear()
            pool.start(duration=8)
            until(lambda: rpc("getbestblockhash") == pending_hash and not pending_path.exists() and not pending_path.with_suffix(".json.tmp").exists(), description="pending block recovery and Core acceptance")
            restored = public("/api/stats")
            assert restored["totals"]["blocks_accepted"] == saved["totals"]["blocks_accepted"] + 1
            assert restored["totals"]["blocks_found"] == saved["totals"]["blocks_found"]
            assert restored["connections"] == 0 and public("/api/info/chart")
            assert public("/api/workers?all=1") == []
            assert_public_identity(public("/api/info"), payout, miner.name)
            recovered_blocks = public("/api/blocks")
            assert_public_identity(recovered_blocks, payout, miner.name)
            recovered = next(row for row in recovered_blocks if row["hash"] == pending_hash)
            assert recovered["userAgent"] == "IndependentPython/1.0" and recovered["extranonce1"] == miner.ex1.hex()
            checked("recovered_block_retains_ua_and_en1_without_btc_address")
            try:
                manage("peers")
                raise AssertionError("Session survived restart")
            except urllib.error.HTTPError as error:
                assert error.code == 401
            login()
            assert persistent_peer in manage("peers/export")
            assert manage("auto")["settings"]["targetPeers"] == 17
            checked("restart_recovers_pending_tmp_statistics_peers_and_rotates_session", {"hash": pending_hash, "blocksAccepted": restored["totals"]["blocks_accepted"]})
            pool.wait(timeout=20)
    except Exception as error:
        pool_log = evidence.directory / "pool.log"
        if pool_log.exists():
            print(pool_log.read_text(errors="replace")[-9000:], file=sys.stderr)
        return 0 if evidence.finish(error) else 1
    return 0 if evidence.finish() else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out" / "bin" / ("zig-solopool.exe" if os.name == "nt" else "zig-solopool"))
    parser.add_argument("--benchmark-shares", type=int, choices=range(0, 1001), default=32, metavar="0..1000")
    sys.exit(run(parser.parse_args()))
