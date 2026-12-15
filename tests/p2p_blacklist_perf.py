"""Measure pool CPU used to save settings with a large blacklist and candidate pool."""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import statistics
import time
from pathlib import Path

from integration import Core, Pool
from matrix_support import Evidence


def process_cpu_ms(process):
    if os.name != "nt":
        fields = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) * 1000 / os.sysconf("SC_CLK_TCK")
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetProcessTimes.argtypes = [ctypes.c_void_p] + [ctypes.POINTER(ctypes.c_ulonglong)] * 4
    kernel.GetProcessTimes.restype = ctypes.c_int
    fields = [ctypes.c_ulonglong() for _ in range(4)]
    if not kernel.GetProcessTimes(int(process._handle), *(ctypes.byref(field) for field in fields)):
        raise ctypes.WinError(ctypes.get_last_error())
    return (fields[2].value + fields[3].value) / 10_000


def sample(core, binary, directory, count, repetitions):
    data = directory / "data"
    data.mkdir(parents=True)
    blocked = [f"23.{2 + i // 62500}.{i // 250 % 250 + 1}.{i % 250 + 1}:8333" for i in range(count)]
    candidates = [f"23.1.{i // 250 + 1}.{i % 250 + 1}:8333" for i in range(4096)]
    settings = {"enabled": False, "targetPeers": 30, "inactiveHours": 24,
                "enableIpv6": False, "fixedInactiveHours": 24}
    state_path = data / "p2p-fast-addresses.json"
    state_path.write_text(json.dumps({"version": 4, "settings": settings, "records": [], "blacklist": blocked}), encoding="utf-8")
    (data / "p2p-fast-auto.json").write_text(json.dumps(candidates), encoding="utf-8")
    config = core.config()
    config["log_level"] = "info"
    config["runtime"] = {"stats_interval_secs": 3600}
    # Keep the real Core template stable and avoid outbound P2P connections.
    pool = Pool(binary, directory, config, duration=600)
    try:
        status = pool.manage("overview")["auto"]
        assert status["blacklistedPeers"] == count and status["candidatePeers"] == 4096, status
        samples = []
        for index in range(repetitions):
            target = 31 if index % 2 == 0 else 30
            before, started = process_cpu_ms(pool.process), time.perf_counter()
            pool.manage("auto", "PUT", {"targetPeers": target})
            samples.append({"cpu_ms": process_cpu_ms(pool.process) - before,
                            "wall_ms": (time.perf_counter() - started) * 1000})
        saved = json.loads(state_path.read_text(encoding="utf-8"))
        assert saved["version"] == 4 and saved["blacklist"] == blocked
        assert saved["settings"]["targetPeers"] == target
        assert json.loads((data / "p2p-fast-auto.json").read_text(encoding="utf-8")) == candidates
        return {"blacklist": count, "candidates": len(candidates), "samples": samples,
                "median_cpu_ms": statistics.median(row["cpu_ms"] for row in samples)}
    finally:
        pool.close()
        core.drain_longpolls()


def run(args):
    parameters = {"blacklist_counts": args.counts, "candidates": 4096, "repetitions": args.repetitions,
                  "platform": os.name, "measurement": "pool process user + kernel CPU time"}
    if args.baseline:
        parameters["baseline_sha256"] = hashlib.sha256(args.baseline.read_bytes()).hexdigest()
    evidence = Evidence("p2p-blacklist-perf", args.pool, parameters)
    core = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        for count in args.counts:
            baseline = None
            if args.baseline:
                baseline = sample(core, args.baseline, evidence.directory / f"baseline-{count}", count, args.repetitions)
                evidence.check(f"baseline_{count}_blocked_peers", baseline)
            final = sample(core, args.pool, evidence.directory / f"final-{count}", count, args.repetitions)
            evidence.check(f"final_{count}_blocked_peers_preserves_state", final)
            if baseline:
                assert baseline["median_cpu_ms"] > 0, "Baseline CPU duration is below the clock resolution"
                reduction = 1 - final["median_cpu_ms"] / baseline["median_cpu_ms"]
                assert reduction >= .8, {"required_reduction": .8, "actual_reduction": reduction,
                                          "baseline": baseline, "final": final}
                evidence.check(f"cpu_reduction_at_least_80_percent_with_{count}_blocked_peers", {"reduction": reduction})
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--bitcoind", type=Path, required=True)
    parser.add_argument("--counts", type=int, nargs="+", default=[4096, 10914, 65536])
    parser.add_argument("--repetitions", type=int, default=5)
    options = parser.parse_args()
    if options.repetitions < 1 or any(count < 1 or count > 65536 for count in options.counts):
        parser.error("Use positive repetitions and blacklist counts between 1 and 65536")
    raise SystemExit(0 if run(options) else 1)
