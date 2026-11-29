"""Deterministic real-Core regressions for late RPC successes during an outage."""
from __future__ import annotations

import argparse
import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

from integration import Core, Pool
from matrix_support import Evidence
from protocol_harness import RpcProxy
from regtest import until
from zmq_harness import EventPublisher


class ResponseGate:
    """Hold one successful RPC result after Core has already produced it."""

    def __init__(self, rpc):
        self.rpc, self.auth = rpc, rpc.auth
        self.lock = threading.Lock()
        self.method = None
        self.held = threading.Event()
        self.release = threading.Event()

    def arm(self, method):
        with self.lock:
            self.held.clear()
            self.release.clear()
            self.method = method

    def __call__(self, method, *params):
        result = self.rpc(method, *params)
        longpoll = method == "getblocktemplate" and params and params[0].get("longpollid")
        with self.lock:
            hold = method == self.method and not longpoll
            if hold:
                self.method = None
        if hold:
            self.held.set()
            if not self.release.wait(15):
                raise RuntimeError("Timed out releasing the controlled RPC response")
        return result


def readiness(pool):
    try:
        with urllib.request.urlopen(pool.base + "/readyz", timeout=4) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def run(args):
    evidence = Evidence("rpc-readiness", args.pool)
    core = pool = proxy = publisher = gate = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        gate = ResponseGate(core.rpc)
        proxy = RpcProxy(gate)
        publisher = EventPublisher()
        config = core.config()
        config["bitcoind"].update(rpc_url=f"http://127.0.0.1:{proxy.port}",
                                  failure_grace_ms=500, zmq_block_urls=[publisher.url])
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=60)
        assert publisher.ready.wait(5), "controlled ZMQ publisher not connected"

        for source in ("longpoll", "event"):
            miner, job = pool.miner("readiness." + source)
            try:
                fields, _, _, _ = miner.solve(job, want_block=False)
                before = pool.get("/api/stats")["job"]
                until(lambda: bool(proxy.longpoll_connections), description="active longpoll before outage")
                if source == "longpoll":
                    # No ZMQ event yet: only longpoll can be checking this guard.
                    gate.arm("getblockhash")
                    block = core.rpc("generatetoaddress", 1, core.payout)[0]
                else:
                    gate.arm("getblocktemplate")
                    block = core.rpc("getbestblockhash")
                    publisher.publish(bytes.fromhex(block)[::-1])
                assert gate.held.wait(5), f"{source} response did not reach the gate"

                proxy.reject_templates.set()
                if source == "longpoll":
                    publisher.publish(bytes.fromhex(block)[::-1])
                else:
                    proxy.disconnect_longpolls()
                until(lambda: not pool.get("/api/stats")["ready"], description="RPC outage detected")
                status, body = readiness(pool)
                assert status == 503 and body["ready"] is False and body["rpc"] is False, (status, body)
                log_start = (pool.directory / "pool.log").stat().st_size
                gate.release.set()

                def discarded():
                    status, body = readiness(pool)
                    assert status == 503 and body["ready"] is False and body["rpc"] is False, (source, status, body)
                    snapshot = pool.get("/api/stats")["job"]
                    assert snapshot["jobId"] == before["jobId"], (source, before, snapshot)
                    assert snapshot["lastRefreshMs"] == before["lastRefreshMs"], (source, before, snapshot)
                    with (pool.directory / "pool.log").open("rb") as log:
                        log.seek(log_start)
                        return b"template_response_superseded" in log.read()

                # Wait for explicit processing of the held result, not a sleep
                # that might finish before the receiving thread is scheduled.
                until(discarded, timeout=5, description=f"{source} stale response discarded")
                assert proxy.reject_templates.is_set()
                until(lambda: (miner.request("mining.submit", fields).get("error") or [None])[0] == 21,
                      description="late response cannot extend the RPC failure grace")
                assert readiness(pool)[0] == 503
                evidence.check(source + "_late_success_cannot_restore_readiness_or_extend_grace")

                proxy.reject_templates.clear()
                def recovered():
                    snapshot = pool.get("/api/stats")
                    return snapshot["ready"] and snapshot["job"]["jobId"] != before["jobId"]
                until(recovered, description="fresh post-failure RPC restores readiness and assignments")
                status, body = readiness(pool)
                assert status == 200 and body["ready"] is True and body["rpc"] is True, (status, body)
                evidence.check(source + "_fresh_request_recovers_after_grace")
            finally:
                gate.release.set()
                miner.close()
    except Exception as error:
        return 0 if evidence.finish(error) else 1
    finally:
        if gate:
            gate.release.set()
        if pool:
            pool.close()
        if proxy:
            proxy.close()
        if publisher:
            publisher.close()
        if core:
            core.close()
    return 0 if evidence.finish() else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    raise SystemExit(run(parser.parse_args()))
