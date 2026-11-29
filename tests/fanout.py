"""Bounded real-Core fanout/slow-reader pressure; reports local samples only."""
from __future__ import annotations
import argparse
import ctypes
import json
import os
import socket
import threading
import time
from pathlib import Path
from integration import Core, Pool
from mask_matrix import ALLOWED
from matrix_support import Evidence
from protocol_harness import RpcProxy
from regtest import ROOT, Miner, until
from zmq_harness import EventPublisher


def rss(pid):
    if os.name == "nt":
        class Counters(ctypes.Structure):
            _fields_ = [("cb", ctypes.c_ulong), ("faults", ctypes.c_ulong)] + [(name, ctypes.c_size_t) for name in
                ("peak", "working", "paged_peak", "paged", "nonpaged_peak", "nonpaged", "pagefile", "pagefile_peak")]
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        psapi.GetProcessMemoryInfo.argtypes = [ctypes.c_void_p, ctypes.POINTER(Counters), ctypes.c_ulong]
        handle = kernel.OpenProcess(0x410, False, pid)
        if not handle: return None
        try:
            counters = Counters(); counters.cb = ctypes.sizeof(counters)
            return counters.working if psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb) else None
        finally:
            kernel.CloseHandle(handle)
    path = Path(f"/proc/{pid}/status")
    if path.exists():
        for line in path.read_text().splitlines():
            if line.startswith("VmRSS:"): return int(line.split()[1]) * 1024
    return None


def percentiles(values):
    values = sorted(values)
    if not values: return {"count": 0}
    return {"count": len(values), **{name: round(values[min(len(values) - 1, int((len(values) - 1) * fraction))], 3)
            for name, fraction in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99), ("max_ms", 1))}}


class TimedMiner(Miner):
    def __init__(self, *args):
        super().__init__(*args)
        self.arrivals = {}

    def read(self):
        message = super().read()
        if message.get("method") == "mining.notify":
            self.arrivals[int(message["params"][0], 16)] = time.perf_counter()
        return message

    def response(self, serial):
        for message in self.messages:
            if message.get("id") == serial: return message
        deadline = time.perf_counter() + 5
        while time.perf_counter() < deadline:
            message = self.read()
            if message.get("id") == serial: return message
        raise TimeoutError("share response deadline exceeded while notifications continued")


def run(args):
    assert args.seconds >= 15 and args.miners >= 2 and args.slow >= 2 and 1 <= args.rate <= 20
    evidence = Evidence("fanout", args.pool, {"seconds": args.seconds, "healthy_miners": args.miners,
                        "slow_miners": args.slow, "requested_template_events_per_second": args.rate,
                        "windows_timer_period_ms": args.windows_timer_period_ms})
    core = pool = proxy = publisher = None
    miners, slow, workers, floods = [], [], [], []
    stopping = threading.Event()
    samples, emissions, errors = [], [], []
    latency = {key: [] for key in ("baseline", "pressure", "recovery")}
    template_applied = {key: [] for key in latency}
    accepted = [0] * args.miners
    stale = [0] * args.miners
    state = {"word": 0, "phase": "baseline"}
    lock = threading.Lock()
    try:
        core = Core(evidence.directory, args.bitcoind)
        proxy = RpcProxy(core.rpc)
        publisher = EventPublisher()
        def transform(result):
            result = dict(result)
            result["version"] = (result["version"] & ~ALLOWED) | ((state["word"] & 65535) << 13)
            return result
        proxy.template_transform = transform
        config = core.config()
        config["log_level"] = "info"
        config["bitcoind"].update(rpc_url=f"http://127.0.0.1:{proxy.port}", zmq_block_urls=[publisher.url])
        config["stratum"].update(idle_timeout_secs=0,
            send_queue_capacity=64, write_timeout_secs=1, clean_broadcast_timeout_ms=1000)
        config["difficulty"].update(retarget_share_burst=65535, retarget_time_secs=3600)
        config["runtime"] = {"keep_old_jobs": 32, "max_retired_jobs": 32, "stats_interval_secs": 3600}
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=args.seconds + 180, console_control=True)
        until(lambda: publisher.ready.is_set(), description="fanout PUB ready")
        pid = int((pool.directory / "pool.pid").read_text()) if os.name == "nt" else pool.process.pid
        for number in range(args.miners):
            miner = TimedMiner(config["stratum"]["listen_port"], f"healthy-{number}")
            miner.socket.settimeout(5)
            miner.initialize(rolling=number % 2 == 0)
            miners.append(miner)

        def worker(number, miner):
            serial = 1
            try:
                while not stopping.is_set():
                    phase = state["phase"]
                    fields, _, _, _ = miner.solve(miner.jobs[-1], extra_seed=serial, want_block=False)
                    started = time.perf_counter()
                    result = miner.request("mining.submit", fields)
                    elapsed = (time.perf_counter() - started) * 1000
                    with lock:
                        latency[phase].append(elapsed)
                        if result["result"] is True: accepted[number] += 1
                        elif result.get("error") and result["error"][0] == 21: stale[number] += 1
                        else: raise AssertionError(result)
                    miner.messages.clear()
                    miner.jobs[:] = miner.jobs[-4:]
                    serial += 1
                    stopping.wait(.2)
            except BaseException as error:
                if not stopping.is_set():
                    with lock: errors.append(f"healthy-{number}: {error}")

        def flood(miner, number):
            payload = (json.dumps({"id": "pressure-" + str(number) + "-" + "x" * 8192,
                                   "method": "mining.ping", "params": []}).encode() + b"\n")
            try:
                for _ in range(512):
                    if stopping.is_set(): break
                    miner.socket.sendall(payload)
            except OSError:
                pass

        for number, miner in enumerate(miners):
            thread = threading.Thread(target=worker, args=(number, miner), daemon=True)
            workers.append(thread); thread.start()
        started = time.perf_counter()
        next_report = started
        previous_phase = None
        peak_retained = 0
        hash_bytes = bytes.fromhex(core.rpc("getbestblockhash"))[::-1]
        while time.perf_counter() - started < args.seconds:
            cycle = time.perf_counter()
            elapsed = cycle - started
            phase = "baseline" if elapsed < args.seconds * .2 else "pressure" if elapsed < args.seconds * .8 else "recovery"
            state["phase"] = phase
            if phase != previous_phase:
                if phase == "pressure":
                    for number in range(args.slow):
                        miner = Miner(config["stratum"]["listen_port"], f"slow-{number}")
                        miner.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
                        miner.socket.settimeout(2)
                        miner.initialize(rolling=number % 2 == 0)
                        slow.append(miner)
                        if number % 2:
                            thread = threading.Thread(target=flood, args=(miner, number), daemon=True)
                            floods.append(thread); thread.start()
                elif phase == "recovery":
                    for miner in slow: miner.close()
                previous_phase = phase
                print("PHASE", phase, flush=True)
            before = pool.get("/api/stats")["job"]["jobId"]
            state["word"] += 1
            triggered = time.perf_counter()
            publisher.publish(hash_bytes)
            snapshot = until(lambda: (s if (s := pool.get("/api/stats"))["job"]["jobId"] > before else None), timeout=4, description="fanout event applied")
            template_applied[phase].append((time.perf_counter() - triggered) * 1000)
            emissions.append((snapshot["job"]["jobId"], cycle, phase))
            assert snapshot["ready"] and not errors, errors
            peak_retained = max(peak_retained, snapshot["job"]["retainedJobs"])
            assert peak_retained <= 65
            if cycle >= next_report:
                sample = {"seconds": round(elapsed, 2), "phase": phase, "rss_bytes": rss(pid),
                          "accepted": sum(accepted), "native_accepted": snapshot["totals"]["accepted"], "connections": snapshot["connections"],
                          "slow_disconnects": snapshot["totals"]["slow_disconnects"], "retained_jobs": snapshot["job"]["retainedJobs"]}
                samples.append(sample)
                if len(samples) > 7:
                    assert sample["accepted"] > samples[-7]["accepted"], "healthy share progress stalled for six seconds"
                if len(samples) % 15 == 0:
                    print("SAMPLE", json.dumps(sample), flush=True)
                    evidence.result["progress"] = sample; evidence.save()
                next_report = cycle + 1
            stopping.wait(max(0, 1 / args.rate - (time.perf_counter() - cycle)))
        stopping.set()
        for thread in workers: thread.join(timeout=7)
        assert not any(thread.is_alive() for thread in workers) and not errors, errors
        for thread in floods: thread.join(timeout=3)
        current = pool.get("/api/stats")
        assert current["connections"] == args.miners and all(count > 0 for count in accepted)
        assert current["totals"]["slow_disconnects"] >= args.slow // 2
        assert current["totals"]["accepted"] == sum(accepted)
        fanout = {key: [] for key in latency}
        missing = []
        for job_id, sent, phase in emissions[:-2]:
            arrivals = [miner.arrivals.get(job_id) for miner in miners]
            if all(value is not None for value in arrivals):
                fanout[phase].append((max(arrivals) - sent) * 1000)
            else:
                missing.append({"job": job_id, "readers": sum(value is not None for value in arrivals)})
        assert not missing, missing[:10]
        for phase in latency:
            assert latency[phase] and fanout[phase]
            assert max(fanout[phase]) < 5000
        evidence.check("healthy_miners_receive_all_observed_jobs_and_continue_shares_through_slow_readers", {
            "accepted_shares": sum(accepted), "stale_shares": sum(stale), "observed_jobs": len(emissions),
            "share_rtt": {key: percentiles(values) for key, values in latency.items()},
            "template_applied_poll_latency": {key: percentiles(values) for key, values in template_applied.items()},
            "all_healthy_notification_latency": {key: percentiles(values) for key, values in fanout.items()},
            "slow_disconnects": current["totals"]["slow_disconnects"], "peak_retained_jobs": peak_retained,
            "accepted_per_miner": accepted.copy(),
            "slow_behaviors": "half passive non-readers; half non-readers with bounded oversized-ID error-response pressure"})
        for miner in miners: miner.socket.settimeout(10)
        miner = miners[0]
        miner.request("mining.ping", [])
        fields, block_hash, _, _ = miner.solve(miner.jobs[-1])
        assert miner.request("mining.submit", fields)["result"] is True
        until(lambda: core.rpc("getbestblockhash") == block_hash, description="post-pressure block accepted")
        until(lambda: pool.get("/api/stats")["totals"]["blocks_accepted"] == 1, description="post-pressure accepted statistics")
        for miner in miners: miner.close()
        miners.clear()
        pool.stop()
        saved = json.loads((pool.directory / "data/stats.json").read_text())
        assert saved["totals"]["accepted"] == sum(accepted) + 1 and saved["totals"]["blocks_accepted"] == 1
        evidence.result["samples"] = samples
        evidence.check("post_pressure_core_acceptance_and_exact_final_statistics", {"hash": block_hash})
        return evidence.finish()
    except BaseException as error:
        evidence.result["samples"] = samples
        evidence.result["worker_errors"] = errors
        evidence.result["share_rtt"] = {key: percentiles(values) for key, values in latency.items()}
        return evidence.finish(error)
    finally:
        stopping.set()
        for miner in miners + slow: miner.close()
        for thread in workers + floods: thread.join(timeout=3)
        if pool: pool.close()
        if publisher: publisher.close()
        if proxy: proxy.close()
        if core: core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--miners", type=int, default=64)
    parser.add_argument("--slow", type=int, default=8)
    parser.add_argument("--rate", type=int, default=10)
    args = parser.parse_args()
    timer = ctypes.WinDLL("winmm") if os.name == "nt" else None
    # Keep Windows scheduling quantization from changing the offered template rate.
    args.windows_timer_period_ms = 1 if timer and timer.timeBeginPeriod(1) == 0 else None
    try:
        raise SystemExit(0 if run(args) else 1)
    finally:
        if args.windows_timer_period_ms:
            timer.timeEndPeriod(args.windows_timer_period_ms)
