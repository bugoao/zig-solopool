"""Check an idle dev pool keeps one longpoll without periodic GBT refreshes."""
from __future__ import annotations

import argparse
import json
import time
import urllib.request
from pathlib import Path

from integration import ROOT, RPC


def run(seconds):
    manifest = json.loads((ROOT / "artifacts/dev-latest.json").read_text())
    config = json.loads(Path(manifest["config"]).read_text())
    bitcoind = config["bitcoind"]
    rpc = RPC(int(bitcoind["rpc_url"].rsplit(":", 1)[1]), bitcoind["rpc_user"], bitcoind["rpc_password"])
    started = time.monotonic()
    samples = 0
    initial_refresh = None
    while time.monotonic() - started < seconds:
        with urllib.request.urlopen(manifest["dashboard"] + "readyz", timeout=3) as response:
            assert json.load(response)["ready"] is True
        with urllib.request.urlopen(manifest["dashboard"] + "api/stats", timeout=3) as response:
            state = json.load(response)
        assert state["ready"], state["job"]
        if initial_refresh is None:
            initial_refresh = state["job"]["lastRefreshMs"]
        assert state["job"]["lastRefreshMs"] == initial_refresh, "Unexpected template refresh while idle"
        assert rpc("getblockcount") == state["job"]["height"] - 1
        commands = rpc("getrpcinfo")["active_commands"]
        assert sum(c["method"] == "getblocktemplate" for c in commands) == 1, commands
        samples += 1
        if samples % 15 == 0:
            print(f"PASS {int(time.monotonic() - started)} seconds, {samples} healthy samples", flush=True)
        time.sleep(1)
    directory = Path(manifest["directory"])
    core_log = (directory / "bitcoin.log").read_text(errors="replace")
    assert "work queue depth exceeded" not in core_log.lower()
    pool_log = (directory / "pool.log").read_text(errors="replace")
    assert "longpoll_paused_until_template_changes" not in pool_log
    result = {"status": "passed", "seconds": round(time.monotonic() - started, 2), "healthy_samples": samples, "periodic_template_refreshes": 0, "active_longpoll_requests": 1, "core_rpc_queue_overflow": False}
    output = ROOT / "artifacts" / ("soak-" + time.strftime("%Y%m%d-%H%M%S") + ".json")
    output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps({**result, "artifact": str(output)}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=120)
    run(parser.parse_args().seconds)
