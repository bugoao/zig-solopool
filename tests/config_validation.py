"""Validate the first-release config schema and its production example."""
from __future__ import annotations

import argparse
import json
import time
import subprocess
import secrets
from pathlib import Path

from integration import ROOT


def run(pool: Path) -> int:
    example = json.loads((ROOT / "config.example.json").read_text(encoding="utf-8"))
    if not {"rpc_url", "rpc_user", "rpc_password"}.issubset(example["bitcoind"]):
        raise AssertionError("The production example is missing current Core RPC fields")
    if "connection_limit" not in example["stratum"]:
        raise AssertionError("The production example does not use the current Stratum connection limit")

    valid = dict(example)
    valid["network"] = "regtest"
    valid["coinbase"] = dict(example["coinbase"], address="mipcBbFg9gMiCh81Kj8tqqdgoZub1ZJRfn")
    valid["bitcoind"] = dict(example["bitcoind"], rpc_user="test", rpc_password="test", p2p_fast_peer=None)
    temporary = ROOT / ".zig-cache" / "tmp" / f"release-config-{secrets.token_hex(6)}.json"
    temporary.parent.mkdir(parents=True, exist_ok=True)
    try:
        temporary.write_text(json.dumps(valid), encoding="utf-8")
        accepted = subprocess.run(
            [str(pool), "--check-config", "--config", str(temporary)],
            capture_output=True,
            text=True,
        )
        if accepted.returncode:
            raise AssertionError("The current production config schema failed native validation: " + accepted.stdout + accepted.stderr)

        invalid = dict(valid)
        invalid["stratum"] = dict(valid["stratum"], unsupported_option=512)
        temporary.write_text(json.dumps(invalid), encoding="utf-8")
        rejected = subprocess.run(
            [str(pool), "--check-config", "--config", str(temporary)],
            capture_output=True,
            text=True,
        )
        if rejected.returncode == 0 or "UnknownField" not in rejected.stdout + rejected.stderr:
            raise AssertionError("An unrecognized configuration field was accepted")
    finally:
        temporary.unlink(missing_ok=True)

    report = ROOT / "artifacts" / f"config-validation-{time.strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(3)}.json"
    report.parent.mkdir(exist_ok=True)
    report.write_text(json.dumps({"status": "passed", "pool": str(pool)}, indent=2), encoding="utf-8")
    print("Current config schema and unknown-field rejection passed")
    print("Evidence:", report)
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    args = parser.parse_args()
    raise SystemExit(run(args.pool.resolve()))
