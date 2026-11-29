"""Real-Core Stratum fan-in: framing, shared I/O threads, memory and teardown."""
from __future__ import annotations

import argparse
import ctypes
import json
import os
import time
from pathlib import Path

from fanout import rss
from integration import Core, Pool
from matrix_support import Evidence
from regtest import ROOT, until


def threads(pid):
    if os.name != "nt":
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("Threads:"):
                return int(line.split()[1])
        raise RuntimeError("Thread counter unavailable")

    class Entry(ctypes.Structure):
        _fields_ = [(name, ctypes.c_ulong) for name in
                    ("size", "usage", "tid", "pid")] + [
                    ("base_priority", ctypes.c_long), ("delta_priority", ctypes.c_long),
                    ("flags", ctypes.c_ulong)]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateToolhelp32Snapshot.argtypes = [ctypes.c_ulong, ctypes.c_ulong]
    kernel.CreateToolhelp32Snapshot.restype = ctypes.c_void_p
    kernel.Thread32First.argtypes = [ctypes.c_void_p, ctypes.POINTER(Entry)]
    kernel.Thread32Next.argtypes = [ctypes.c_void_p, ctypes.POINTER(Entry)]
    kernel.CloseHandle.argtypes = [ctypes.c_void_p]
    snapshot = kernel.CreateToolhelp32Snapshot(4, 0)
    if snapshot == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        count = 0
        entry = Entry()
        entry.size = ctypes.sizeof(entry)
        more = kernel.Thread32First(snapshot, ctypes.byref(entry))
        while more:
            if entry.pid == pid:
                count += 1
            more = kernel.Thread32Next(snapshot, ctypes.byref(entry))
        return count
    finally:
        kernel.CloseHandle(snapshot)


def run(args):
    if args.miners < 2:
        raise ValueError("Use at least two miners")
    evidence = Evidence("stratum-io", args.pool, {
        "miners": args.miners, "baseline": args.baseline,
        "platform": os.name, "measurement": "native process RSS and OS thread count"})
    core = pool = None
    miners = []
    try:
        core = Core(evidence.directory, args.bitcoind)
        config = core.config()
        config["log_level"] = "warn"
        config["stratum"].update(idle_timeout_secs=0, max_connections=1)
        config["runtime"] = {"stats_interval_secs": 3600}
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=180)
        pid = pool.process.pid
        time.sleep(.25)
        before = {"rss_bytes": rss(pid), "threads": threads(pid)}
        for number in range(args.miners):
            miner, job = pool.miner("io-worker-" + str(number), rolling=number % 2 == 0)
            miners.append((miner, job))
            if (number + 1) % 128 == 0:
                print("CONNECTED", number + 1, flush=True)
        assert pool.get("/api/stats")["connections"] == args.miners
        assert len({miner.ex1 for miner, _ in miners}) == args.miners
        assert len(pool.get("/api/workers")) == args.miners
        after = {"rss_bytes": rss(pid), "threads": threads(pid)}
        evidence.check("all_miners_authorized_with_unique_extranonces", {"miners": args.miners})
        if not args.baseline:
            assert after["threads"] <= before["threads"] + 8, (before, after)
        evidence.check("thread_and_memory_sample", {
            "before": before, "after": after,
            "thread_delta": after["threads"] - before["threads"],
            "rss_delta_bytes": after["rss_bytes"] - before["rss_bytes"]})

        miner = miners[0][0]
        ids, payload = [], b""
        for _ in range(16):
            miner.serial += 1
            ids.append(miner.serial)
            payload += json.dumps({"id": miner.serial, "method": "mining.ping", "params": []}).encode() + b"\n"
        miner.socket.sendall(payload[:7])
        time.sleep(.01)
        miner.socket.sendall(payload[7:])
        for serial in ids:
            assert miner.response(serial)["result"] is True
        evidence.check("fragmented_and_pipelined_requests_preserve_response_order")
        for index in (0, len(miners) - 1):
            miner, job = miners[index]
            fields, _, _, _ = miner.solve(job, want_block=False)
            assert miner.request("mining.submit", fields)["result"] is True
        evidence.check("first_and_last_miner_continue_to_submit_valid_shares")
        for miner, _ in miners:
            miner.close()
        miners.clear()
        until(lambda: pool.get("/api/stats")["connections"] == 0,
              description="all Stratum I/O test miners disconnected")
        evidence.check("all_connections_close_without_stranding_workers")
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        for miner, _ in miners:
            miner.close()
        if pool:
            pool.close()
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin" / ("zig-solopool.exe" if os.name == "nt" else "zig-solopool"))
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--miners", type=int, default=512)
    parser.add_argument("--baseline", action="store_true", help="Record the old binary without enforcing constant thread count")
    options = parser.parse_args()
    options.pool, options.bitcoind = options.pool.resolve(), options.bitcoind.resolve()
    raise SystemExit(0 if run(options) else 1)
