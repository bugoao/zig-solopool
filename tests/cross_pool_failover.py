"""Exercise Stratum failover and failback between two real local pools."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import hashlib
import select
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from integration import Core, Pool, until
from matrix_support import Evidence
from protocol_harness import RpcProxy


GRACE_SECONDS = 4
DEFAULT_GRACE_SECONDS = {"zig": 30, "miningcore": 30}
MINER_COUNT = 4


class HungRpc:
    def __init__(self, rpc):
        self.rpc, self.auth = rpc, rpc.auth
        self.arrived = threading.Event()
        self.release = threading.Event()
        self.release.set()

    def __call__(self, method, *params):
        if method in {"getbestblockhash", "getblockchaininfo", "getblocktemplate"} and not self.release.is_set():
            self.arrived.set()
            if not self.release.wait(max(DEFAULT_GRACE_SECONDS.values()) + 30):
                raise RuntimeError("Test did not release the RPC outage")
        return self.rpc(method, *params)


class MiningcorePool(Pool):
    def start(self, duration):
        self.process = subprocess.Popen(
            [str(self.binary), "--config", str(self.file)], cwd=self.directory,
            stdout=self.log, stderr=subprocess.STDOUT,
        )
        until(lambda: ready(self), description="Miningcore readiness")


def ready(pool):
    assert pool.process.poll() is None, (pool.directory / "pool.log").read_text(errors="replace")[-3500:]
    try:
        with urllib.request.urlopen(pool.base + "/readyz", timeout=2) as response:
            assert response.status == 200, response.status
            return True
    except urllib.error.HTTPError as error:
        assert error.code == 503, error.code
        return False


def start_pool(stack, name, binary, bitcoind, directory, default_grace):
    directory.mkdir()
    core = stack.enter_context(closing(Core(directory, bitcoind)))
    rpc = HungRpc(core.rpc)
    proxy = stack.enter_context(closing(RpcProxy(rpc)))
    stack.callback(rpc.release.set)
    config = core.config()
    config["bitcoind"].update(rpc_url=f"http://127.0.0.1:{proxy.port}")
    if name == "zig":
        if not default_grace:
            config["bitcoind"]["failure_grace_ms"] = GRACE_SECONDS * 1000
        pool_type = Pool
    else:
        if not default_grace:
            config["runtime"] = {"rpc_outage_grace_secs": GRACE_SECONDS}
        config["log_level"] = "Debug"
        pool_type = MiningcorePool
    pool = stack.enter_context(closing(pool_type(binary, directory / "pool", config, duration=300)))
    return pool, core, rpc


def check_share(miner, job, seed=0):
    fields, _, _, _ = miner.solve(job, extra_seed=seed, want_block=False)
    response = miner.request("mining.submit", fields)
    assert response["result"] is True, response


def latest_job(miner):
    while b"\n" in miner.buffer or select.select([miner.socket], [], [], 0)[0]:
        miner.read()
    return miner.jobs[-1]


def connect(stack, pool, worker, tip):
    miner, job = pool.miner(worker, rolling=False, timeout=15)
    received = time.monotonic()
    stack.callback(miner.close)
    assert miner.previous_hash(job) == tip and job[8] is True, (worker, job, tip)
    check_share(miner, job)
    return miner, job, received


def wait_for_disconnect(sock):
    try:
        while sock.recv(65536):
            pass
    except (ConnectionResetError, ConnectionAbortedError):
        pass


def failover(evidence, pool_name, primary, backup, grace):
    primary_pool, primary_core, rpc = primary
    backup_pool, backup_core, _ = backup
    old_tip = primary_core.rpc("getbestblockhash")
    backup_tip = backup_core.rpc("getbestblockhash")
    assert old_tip != backup_tip
    rpc.arrived.clear()

    with ExitStack() as stack, ThreadPoolExecutor(max_workers=MINER_COUNT) as workers:
        cohort = [connect(stack, primary_pool, f"{pool_name}.miner{i}", old_tip)[0]
                  for i in range(MINER_COUNT)]
        anchor, _, _ = connect(stack, backup_pool, f"{pool_name}.backup", backup_tip)
        for miner in cohort:
            miner.socket.settimeout(grace + 20)
        started = time.monotonic()
        rpc.release.clear()

        def switch(miner):
            wait_for_disconnect(miner.socket)
            disconnected = round(time.monotonic() - started, 3)
            backup_miner, job, received = connect(stack, backup_pool, miner.name, backup_tip)
            report = {"worker": miner.name, "disconnect_seconds": disconnected,
                      "backup_job_seconds": round(received - started, 3), "backup_job": job[0]}
            return backup_miner, report

        try:
            transfers = [workers.submit(switch, miner) for miner in cohort]
            assert rpc.arrived.wait(15), "Primary RPC did not reach the hang"
            until(lambda: not ready(primary_pool), timeout=30, description="primary readiness returns 503")
            switched = [future.result() for future in transfers]
            assert ready(backup_pool)
            check_share(anchor, latest_job(anchor), seed=1)
            with socket.create_connection(("127.0.0.1", primary_pool.config["stratum"]["listen_port"]), timeout=2) as rejected:
                wait_for_disconnect(rejected)
            assert not ready(primary_pool)
            fresh_tip = primary_core.rpc("generatetoaddress", 1, primary_core.payout)[0]
            assert fresh_tip != old_tip and fresh_tip != backup_tip
        finally:
            released = time.monotonic()
            rpc.release.set()

        until(lambda: ready(primary_pool), description="primary ready after verified Core template")

        def failback(transfer):
            backup_miner, report = transfer
            check_share(backup_miner, latest_job(backup_miner), seed=1)
            with ExitStack() as connection:
                _, job, received = connect(connection, primary_pool, backup_miner.name, fresh_tip)
                backup_miner.close()
                return dict(report, recovered_clean_job=job[0],
                            recovered_clean_job_seconds=round(received - started, 3),
                            rpc_release_to_clean_job_seconds=round(received - released, 3))

        recovered = list(workers.map(failback, switched))
        assert ready(backup_pool)
        check_share(anchor, latest_job(anchor), seed=2)

    evidence.check(pool_name + "_primary_fails_over_and_recovers", {
        "grace_seconds": grace,
        "rpc_release_seconds": round(released - started, 3),
        "old_primary_tip": old_tip,
        "backup_tip": backup_tip,
        "recovered_primary_tip": fresh_tip,
        "miners": recovered,
    })


def recover_during_grace(evidence, pool_name, primary, grace):
    pool, core, rpc = primary
    tip = core.rpc("getbestblockhash")
    rpc.arrived.clear()
    with ExitStack() as stack, ThreadPoolExecutor(max_workers=MINER_COUNT) as workers:
        cohort = [connect(stack, pool, f"{pool_name}.short{i}", tip) for i in range(MINER_COUNT)]
        started = time.monotonic()
        rpc.release.clear()
        try:
            assert rpc.arrived.wait(15), "Short outage did not reach the RPC proxy"
            until(lambda: not ready(pool), timeout=25, description="short outage returns 503")
            for miner, job, _ in cohort:
                check_share(miner, job, seed=1)
        finally:
            released = time.monotonic()
            rpc.release.set()
        assert released - started < grace

        def receive_clean_work(entry):
            miner, old_job, _ = entry
            job = miner.wait_job(previous_hash=tip, job_id=int(old_job[0], 16) + 1)
            received = time.monotonic()
            assert job[8] is True, (miner.name, job)
            check_share(miner, job)
            return {"worker": miner.name, "old_job": old_job[0], "clean_job": job[0],
                    "clean_job_seconds": round(received - started, 3),
                    "rpc_release_to_clean_job_seconds": round(received - released, 3)}

        recovered = list(workers.map(receive_clean_work, cohort))
        assert ready(pool) and core.rpc("getbestblockhash") == tip
    evidence.check(pool_name + "_same_connections_receive_clean_jobs_during_grace", {
        "grace_seconds": grace, "tip": tip,
        "rpc_release_seconds": round(released - started, 3), "miners": recovered,
    })


def run(args):
    evidence = Evidence("cross-pool-failover", args.pool, {
        "miners_per_direction": MINER_COUNT,
        "default_grace": args.default_grace,
        "miningcore_sha256": hashlib.sha256(
            args.miningcore.with_suffix(".dll").read_bytes()).hexdigest(),
    })
    grace = DEFAULT_GRACE_SECONDS if args.default_grace else dict.fromkeys(DEFAULT_GRACE_SECONDS, GRACE_SECONDS)
    try:
        with ExitStack() as stack:
            zig = start_pool(stack, "zig", args.pool, args.bitcoind, evidence.directory / "zig", args.default_grace)
            miningcore = start_pool(stack, "miningcore", args.miningcore, args.bitcoind,
                                    evidence.directory / "miningcore", args.default_grace)
            failover(evidence, "zig", zig, miningcore, grace["zig"])
            failover(evidence, "miningcore", miningcore, zig, grace["miningcore"])
            if args.default_grace:
                recover_during_grace(evidence, "zig", zig, grace["zig"])
                recover_during_grace(evidence, "miningcore", miningcore, grace["miningcore"])
    except Exception as error:
        return 0 if evidence.finish(error) else 1
    return 0 if evidence.finish() else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True, help="Zig SoloPool executable")
    parser.add_argument("--miningcore", type=Path, required=True, help="Published Miningcore executable")
    parser.add_argument("--bitcoind", type=Path, required=True, help="Bitcoin Core executable")
    parser.add_argument("--default-grace", action="store_true",
                        help="Use each pool's default RPC grace and also test recovery on existing connections")
    args = parser.parse_args()
    args.miningcore = args.miningcore.resolve()
    raise SystemExit(run(args))
