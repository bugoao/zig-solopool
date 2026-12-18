"""Deterministic real-Core regressions for template races and RPC outages."""
from __future__ import annotations

import argparse
import json
import socket
import threading
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path

from integration import Core, Pool, until
from matrix_support import Evidence
from protocol_harness import RpcProxy
from zmq_harness import EventPublisher


class HeldResponse:
    def __init__(self):
        self.arrived = threading.Event()
        self.release = threading.Event()
        self.result = None


class ResponseGate:
    """Hold successful results at the proxy, independently for GBT and longpoll."""

    def __init__(self, rpc):
        self.rpc, self.auth = rpc, rpc.auth
        self.lock = threading.Lock()
        self.armed = {}
        self.reject_fresh_templates = threading.Event()

    @contextmanager
    def hold(self, method, *, longpoll=False):
        key = (method, longpoll)
        response = HeldResponse()
        with self.lock:
            assert key not in self.armed
            self.armed[key] = response
        try:
            yield response
        finally:
            with self.lock:
                if self.armed.get(key) is response:
                    del self.armed[key]
            response.release.set()

    def __call__(self, method, *params):
        longpoll = bool(method == "getblocktemplate" and params and params[0].get("longpollid"))
        if self.reject_fresh_templates.is_set() and (
            method == "getbestblockhash" or (method == "getblocktemplate" and not longpoll)
        ):
            raise RuntimeError("Injected health probe and ordinary GBT outage")
        result = self.rpc(method, *params)
        with self.lock:
            response = self.armed.pop((method, longpoll), None)
        if response is None:
            return result
        response.result = result
        response.arrived.set()
        if not response.release.wait(15):
            raise RuntimeError("Timed out releasing the controlled RPC response")
        return response.result


def readiness(pool):
    try:
        with urllib.request.urlopen(pool.base + "/readyz", timeout=4) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def log_since(pool, offset):
    with (pool.directory / "pool.log").open("rb") as log:
        log.seek(offset)
        return log.read().decode(errors="replace")


def wait_for_log(pool, offset, message, *fields):
    return until(lambda: any(message in line and all(field in line for field in fields)
                             for line in log_since(pool, offset).splitlines()),
                 timeout=5, description=f"{message} {' '.join(fields)}")


def guard_calls(proxy):
    return proxy.call_count("getblockchaininfo"), proxy.call_count("getblockhash")


def check_template_race(core, pool, proxy, publisher, gate, evidence):
    path = pool.directory / "pool.log"
    for winner in ("zmq_hashblock", "longpoll"):
        until(lambda: bool(proxy.longpoll_connections), description="armed longpoll for race")
        offset = path.stat().st_size
        with gate.hold("getblocktemplate", longpoll=True) as longpoll, gate.hold("getblocktemplate") as direct:
            block = core.rpc("generatetoaddress", 1, core.payout)[0]
            publisher.publish(bytes.fromhex(block))
            assert longpoll.arrived.wait(5) and direct.arrived.wait(5)
            previous = proxy.call_count("getblocktemplate", longpoll=True)
            first, second = (direct, longpoll) if winner == "zmq_hashblock" else (longpoll, direct)
            # Core can advance curtime between requests. Make the late result
            # an exact duplicate so its guard bypass is deterministic.
            second.result = first.result
            first.release.set()
            height = first.result["height"]
            wait_for_log(pool, offset, "new block", f"source={winner}", f"height={height} ")
            before = guard_calls(proxy)
            second.release.set()
            if winner == "zmq_hashblock":
                wait_for_log(pool, offset, "template_refresh_skipped", "source=longpoll", "reason=identical_applied_gbt")
                assert guard_calls(proxy) == before
            else:
                wait_for_log(pool, offset, "template_response_superseded", "source=zmq_hashblock")
        until(lambda: proxy.call_count("getblocktemplate", longpoll=True) > previous and bool(proxy.longpoll_connections),
              description="longpoll rearmed after race")

        offset = path.stat().st_size
        before = guard_calls(proxy), proxy.call_count("getblocktemplate")
        publisher.publish(bytes.fromhex(block))
        wait_for_log(pool, offset, "template_refresh_skipped", "reason=already_applied_tip")
        publisher.publish(bytes.fromhex(core.rpc("getblock", block, 0)), topic=b"rawblock")
        wait_for_log(pool, offset, "template_refresh_skipped", "source=zmq_rawblock", "reason=already_applied_tip")
        assert (guard_calls(proxy), proxy.call_count("getblocktemplate")) == before
        evidence.check(winner + "_publishes_first_and_confirmed_zmq_events_skip_all_reads")

    offset = path.stat().st_size
    with gate.hold("getblocktemplate", longpoll=True) as longpoll, gate.hold("getblockhash") as direct_guard:
        block = core.rpc("generatetoaddress", 1, core.payout)[0]
        publisher.publish(bytes.fromhex(block))
        assert longpoll.arrived.wait(5) and direct_guard.arrived.wait(5)
        before = proxy.call_count("getblocktemplate")
        longpoll.release.set()
        wait_for_log(pool, offset, "new block", "source=longpoll")
        direct_guard.release.set()
        wait_for_log(pool, offset, "template_refresh_skipped", "reason=tip_applied_during_guard")
        assert proxy.call_count("getblocktemplate") == before
    evidence.check("longpoll_published_during_zmq_guard_skips_followup_gbt")


def check_invalidated_longpoll(core, pool, proxy, gate, evidence):
    until(lambda: bool(proxy.longpoll_connections), description="armed Longpoll before reorg")
    with gate.hold("getblocktemplate", longpoll=True) as stale:
        block = core.rpc("generatetoaddress", 1, core.payout)[0]
        assert stale.arrived.wait(5) and stale.result["previousblockhash"] == block
        core.rpc("invalidateblock", block)
        offset = (pool.directory / "pool.log").stat().st_size
        stale.release.set()
        wait_for_log(pool, offset, "template_refresh_skipped", "source=longpoll", "reason=gbt_tip_superseded")
        # A fresh direct GBT on the valid branch can update the job ID.
        assert pool.get("/api/stats")["job"]["height"] < stale.result["height"]
    core.rpc("reconsiderblock", block)
    until(lambda: pool.get("/api/stats")["job"]["height"] == stale.result["height"],
          description="authoritative GBT after restoring the invalidated block")
    evidence.check("delayed_longpoll_cannot_publish_a_core_invalidated_parent")


def check_same_tip_update(core, pool, proxy, publisher, gate, evidence):
    until(lambda: bool(proxy.longpoll_connections), description="armed longpoll before transaction update")
    offset = (pool.directory / "pool.log").stat().st_size
    with gate.hold("getblocktemplate", longpoll=True) as longpoll, gate.hold("getblocktemplate") as direct:
        block = core.rpc("generatetoaddress", 1, core.payout)[0]
        publisher.publish(bytes.fromhex(block))
        assert longpoll.arrived.wait(5) and direct.arrived.wait(5)
        direct.release.set()
        wait_for_log(pool, offset, "new block", "source=zmq_hashblock", "txs=0 ")
        destination = core.wallet("getnewaddress", "race-update", "bech32")
        txid = core.wallet("sendtoaddress", destination, 1)

        def updated_template():
            result = core.rpc("getblocktemplate", {"rules": ["segwit"]})
            assert result["previousblockhash"] == block
            return result if any(tx["txid"] == txid for tx in result["transactions"]) else None

        longpoll.result = until(updated_template, timeout=10, description="Core rebuilds the same-tip template")
        # Force the same cursor to exercise content verification as well as tip equality.
        longpoll.result["longpollid"] = direct.result["longpollid"]
        before = guard_calls(proxy)
        longpoll.release.set()
        wait_for_log(pool, offset, "template update", "source=longpoll", "txs=1 ")
        # The chain guard and the final parent check both read blockchaininfo.
        assert guard_calls(proxy) == (before[0] + 2, before[1] + 1)
    evidence.check("same_tip_longpoll_with_changed_transactions_validates_and_publishes")


def check_submitold(core, pool, proxy, publisher, gate, evidence):
    until(lambda: bool(proxy.longpoll_connections), description="armed longpoll before submitold update")
    with gate.hold("getblocktemplate", longpoll=True) as longpoll, gate.hold("getblocktemplate") as direct:
        block = core.rpc("generatetoaddress", 1, core.payout)[0]
        publisher.publish(bytes.fromhex(block))
        assert longpoll.arrived.wait(5) and direct.arrived.wait(5)
        direct.result["submitold"] = True
        longpoll.result = dict(direct.result, submitold=False)
        direct.release.set()
        until(lambda: pool.get("/api/stats")["job"]["height"] == direct.result["height"],
              description="first GBT with submitold enabled")
        miner, old_job = pool.miner("readiness.submitold", timeout=5)
        try:
            assert miner.previous_hash(old_job) == block
            old_share, _, _, _ = miner.solve(old_job, want_block=False)
            offset = (pool.directory / "pool.log").stat().st_size
            longpoll.release.set()
            wait_for_log(pool, offset, "template update", "source=longpoll", "clean_jobs=true")
            job = miner.wait_job(previous_hash=block, job_id=int(old_job[0], 16) + 1)
            assert job[-1] is True, job
            response = miner.request("mining.submit", old_share)
            assert (response.get("error") or [None])[0] == 21, response
        finally:
            miner.close()
    evidence.check("same_template_submitold_false_cleans_work_and_rejects_old_assignments")


def check_transport_recovery(core, pool, proxy, publisher, gate, evidence):
    path = pool.directory / "pool.log"
    until(lambda: bool(proxy.longpoll_connections), description="armed longpoll before single EOF")
    with gate.hold("getblocktemplate", longpoll=True) as longpoll:
        block = core.rpc("generatetoaddress", 1, core.payout)[0]
        assert longpoll.arrived.wait(5)
        previous = proxy.call_count("getblocktemplate", longpoll=True)
        before = proxy.call_count("getblocktemplate")
        offset = path.stat().st_size
        proxy.close_before_headers("getblocktemplate", 1)
        publisher.publish(bytes.fromhex(block))
        wait_for_log(pool, offset, "new block", "source=zmq_hashblock")
        assert proxy.call_count("getblocktemplate") == before + 2
        assert readiness(pool)[0] == 200
        logs = log_since(pool, offset)
        assert "RPC reconnected method=getblocktemplate" in logs
        assert "template refresh failed" not in logs
    evidence.check("single_pre_head_close_retries_once_and_preserves_readiness")

    until(lambda: proxy.call_count("getblocktemplate", longpoll=True) > previous and bool(proxy.longpoll_connections),
          description="armed longpoll before repeated EOFs")
    with gate.hold("getblocktemplate", longpoll=True) as longpoll:
        block = core.rpc("generatetoaddress", 1, core.payout)[0]
        assert longpoll.arrived.wait(5)
        before = proxy.call_count("getblocktemplate")
        offset = path.stat().st_size
        proxy.close_before_headers("getblocktemplate", 20)
        try:
            publisher.publish(bytes.fromhex(block))
            wait_for_log(pool, offset, "template refresh failed", "source=zmq_hashblock", "reason=HttpConnectionClosing")
            assert readiness(pool)[0] == 503
            assert proxy.call_count("getblocktemplate") >= before + 2
            proxy.disconnect_longpolls()
            wait_for_log(pool, offset, "template refresh failed", "source=longpoll")
        finally:
            proxy.close_before_headers("getblocktemplate", 0)
        until(lambda: readiness(pool)[0] == 200, timeout=5, description="ordinary GBT restores readiness")
    evidence.check("repeated_eofs_and_disconnected_longpoll_warn_and_recover")


def check_longpoll_wins_recovery(core, pool, proxy, publisher, gate, evidence):
    miner, old_job = pool.miner("readiness.short-outage")
    try:
        until(lambda: bool(proxy.longpoll_connections), description="armed Longpoll before short outage")
        previous = proxy.call_count("getblocktemplate", longpoll=True)
        offset = (pool.directory / "pool.log").stat().st_size
        with gate.hold("getblocktemplate") as direct, gate.hold("getblocktemplate", longpoll=True) as longpoll:
            proxy.disconnect_longpolls()
            assert direct.arrived.wait(4), "fresh ordinary GBT was not requested"
            assert readiness(pool)[0] == 503
            until(lambda: proxy.call_count("getblocktemplate", longpoll=True) > previous and
                  bool(proxy.longpoll_connections), description="fresh Longpoll rearmed during outage")
            block = core.rpc("generatetoaddress", 1, core.payout)[0]
            publisher.publish(bytes.fromhex(block))
            assert longpoll.arrived.wait(4) and longpoll.result["previousblockhash"] == block
            direct.result = longpoll.result
            longpoll.release.set()
            wait_for_log(pool, offset, "new block", "source=longpoll", "clean_jobs=true")
            fresh = miner.wait_job(previous_hash=block)
            assert fresh[8] is True and fresh[0] != old_job[0], fresh
            assert readiness(pool)[0] == 200
            direct.release.set()
            wait_for_log(pool, offset, "template_response_superseded", "source=event")
            assert pool.get("/api/stats")["job"]["jobId"] == int(fresh[0], 16)
    finally:
        miner.close()
    evidence.check("fresh_longpoll_wins_short_rpc_recovery_and_duplicate_gbt_does_not_republish")


def run(args):
    evidence = Evidence("rpc-readiness", args.pool)
    core = pool = proxy = publisher = gate = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        gate = ResponseGate(core.rpc)
        proxy = RpcProxy(gate)
        proxy.network_hashrate_result = 123456789
        proxy.reject_network_hashrate.set()
        publisher = EventPublisher()
        config = core.config()
        assert not config["p2p"]["enabled"]
        config["bitcoind"].update(rpc_url=f"http://127.0.0.1:{proxy.port}",
                                  rpc_timeout_ms=5000, failure_grace_ms=2400, zmq_block_urls=[publisher.url])
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=90)
        assert publisher.ready.wait(5), "controlled ZMQ publisher not connected"
        until(lambda: proxy.call_count("getnetworkhashps") > 0, description="initial network hashrate RPC")
        stats = pool.get("/api/stats")
        assert stats["ready"] is True and stats["networkHashRate"] is None, stats
        proxy.reject_network_hashrate.clear()
        until(
            lambda: pool.get("/api/stats")["networkHashRate"] == 123456789,
            timeout=20,
            description="network hashrate retry after transient RPC failure",
        )
        assert (24,) in proxy.network_hashrate_params, proxy.network_hashrate_params
        assert pool.get("/api/stats")["ready"] is True
        evidence.check("network_hashrate_uses_recent_24_blocks_and_recovers_independently")
        check_template_race(core, pool, proxy, publisher, gate, evidence)
        check_submitold(core, pool, proxy, publisher, gate, evidence)
        check_same_tip_update(core, pool, proxy, publisher, gate, evidence)
        check_transport_recovery(core, pool, proxy, publisher, gate, evidence)
        check_longpoll_wins_recovery(core, pool, proxy, publisher, gate, evidence)
        check_invalidated_longpoll(core, pool, proxy, gate, evidence)

        for source in ("longpoll", "event"):
            miner, _ = pool.miner("readiness." + source)
            try:
                until(lambda: bool(proxy.longpoll_connections), description="active longpoll before outage")
                with gate.hold("getblocktemplate", longpoll=source == "longpoll") as response:
                    if source == "longpoll":
                        # Hold the actual Longpoll result before its guard. Fail ordinary
                        # GBTs before advancing the tip so none can publish that height.
                        gate.reject_fresh_templates.set()
                        block = core.rpc("generatetoaddress", 1, core.payout)[0]
                    else:
                        # An unconfirmed notification forces an ordinary GBT at the current tip.
                        publisher.publish(bytes(32))
                    assert response.arrived.wait(5), f"{source} response did not reach the gate"
                    if source == "longpoll":
                        assert response.result["previousblockhash"] == block
                    gate.reject_fresh_templates.set()
                    until(lambda: readiness(pool)[1]["rpc"] is False, description="RPC outage detected")
                    status, body = readiness(pool)
                    assert status == 503 and body["ready"] is False and body["rpc"] is False, (status, body)
                    before = pool.get("/api/stats")["job"]
                    log_start = (pool.directory / "pool.log").stat().st_size

                def discarded():
                    status, body = readiness(pool)
                    assert status == 503 and body["ready"] is False and body["rpc"] is False, (source, status, body)
                    snapshot = pool.get("/api/stats")["job"]
                    assert snapshot["jobId"] == before["jobId"], (source, before, snapshot)
                    assert snapshot["lastRefreshMs"] == before["lastRefreshMs"], (source, before, snapshot)
                    return any(
                        "template_response_superseded" in line and
                        ("source=longpoll" in line) == (source == "longpoll")
                        for line in log_since(pool, log_start).splitlines()
                    )

                # Wait for explicit processing of the held result, not a sleep
                # that might finish before the receiving thread is scheduled.
                until(discarded, timeout=5, description=f"{source} stale response discarded")
                assert gate.reject_fresh_templates.is_set()
                until(lambda: miner_disconnected(miner),
                      description="RPC failure grace closes the miner connection")
                assert readiness(pool)[0] == 503
                evidence.check(source + "_late_success_cannot_restore_readiness_or_extend_grace")

                gate.reject_fresh_templates.clear()
                def recovered():
                    snapshot = pool.get("/api/stats")
                    return snapshot["ready"] and snapshot["job"]["jobId"] != before["jobId"]
                until(recovered, description="fresh post-failure RPC restores readiness and assignments")
                status, body = readiness(pool)
                assert status == 200 and body["ready"] is True and body["rpc"] is True, (status, body)
                recovered_miner, clean = pool.miner("recovered." + source)
                try:
                    assert clean[8] and int(clean[0], 16) != before["jobId"], clean
                finally:
                    recovered_miner.close()
                evidence.check(source + "_fresh_request_recovers_after_grace")
            finally:
                gate.reject_fresh_templates.clear()
                miner.close()
    except Exception as error:
        return 0 if evidence.finish(error) else 1
    finally:
        if pool:
            pool.close()
        if proxy:
            proxy.close()
        if publisher:
            publisher.close()
        if core:
            core.close()
    return 0 if evidence.finish() else 1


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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    raise SystemExit(run(parser.parse_args()))
