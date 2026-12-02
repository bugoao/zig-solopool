"""Convert nested JSON or environment-style JSON/.env into the native config."""
from __future__ import annotations

import argparse
import copy
import json
import math
import os
import subprocess
import sys
import tempfile
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIELDS = {
    "NETWORK": "network", "LOG_LEVEL": "log_level",
    "BITCOIN_RPC_URL": "bitcoind.rpc_url", "BITCOIN_RPC_USER": "bitcoind.rpc_user", "BITCOIN_RPC_PASSWORD": "bitcoind.rpc_password",
    "BITCOIN_RPC_COOKIEFILE": "bitcoind.rpc_cookie_file", "BITCOIN_RPC_TIMEOUT": "bitcoind.rpc_timeout_ms", "BITCOIN_RPC_FAILURE_GRACE_MS": "bitcoind.failure_grace_ms",
    "BITCOIN_P2P_FAST_PEER": "bitcoind.p2p_fast_peer", "BITCOIN_P2P_FAST_JOB_TIMEOUT_MS": "bitcoind.p2p_fast_job_timeout_ms",
    "EXTRANONCE1_BYTES": "stratum.extranonce1_size", "EXTRANONCE2_BYTES": "stratum.extranonce2_size", "STRATUM_PORT": "stratum.listen_port", "STRATUM_HOST": "stratum.listen_addr",
    "API_PORT": "api.listen_port", "API_HOST": "api.listen_addr", "API_PUBLIC_ORIGIN": "api.public_origin", "P2P_FAST_PEER_UUID": "api.p2p_fast_peer_uuid",
    "DIFFICULTY_MIN": "difficulty.min", "DIFFICULTY_MAX": "difficulty.max", "DIFFICULTY_DEFAULT": "difficulty.default",
    "DIFFICULTY_RETARGET_INTERVAL_SECONDS": "difficulty.retarget_time_secs", "DIFFICULTY_RETARGET_SHARE_BURST": "difficulty.retarget_share_burst",
    "DIFFICULTY_VARIANCE_PERCENT": "difficulty.variance_percent", "DIFFICULTY_RETARGET_SMOOTHING": "difficulty.retarget_smoothing",
    "DIFFICULTY_MAX_STEP_UP": "difficulty.max_step_up", "DIFFICULTY_MAX_STEP_UP_BURST": "difficulty.max_step_up_burst", "DIFFICULTY_MAX_STEP_DOWN": "difficulty.max_step_down",
    "POOL_IDENTIFIER": "coinbase.message",
}
NULLABLE = {"bitcoind.p2p_fast_peer", "api.p2p_fast_peer_uuid", "api.public_origin"}
FLOATS = {"difficulty." + name for name in (
    "min", "max", "default", "target_time_secs", "retarget_time_secs", "variance_percent",
    "retarget_smoothing", "max_step_up", "max_step_up_burst", "max_step_down")}


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON setting")
        result[key] = value
    return result


def read_source(path):
    text = path.read_text(encoding="utf-8-sig")
    if path.suffix.lower() == ".json" or text.lstrip().startswith("{"):
        value = json.loads(text, object_pairs_hook=unique_object)
        if not isinstance(value, dict):
            raise ValueError("Configuration must be an object")
        return value
    result = {}
    for number, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:]
        if "=" not in line:
            raise ValueError(f"Invalid assignment on line {number}")
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if not key or not all(c.isalnum() or c == "_" for c in key):
            raise ValueError(f"Invalid setting name on line {number}")
        if value.startswith(('"', "'")):
            end = value.rfind(value[0])
            if end == 0 or (value[end + 1:].strip() and not value[end + 1:].strip().startswith("#")):
                raise ValueError(f"Unterminated quoted value on line {number}")
            value = value[1:end]
        else:
            value = value.split(" #", 1)[0].rstrip()
        if key in result:
            raise ValueError(f"Duplicate setting {key}")
        result[key] = value
    return result


def convert(source, payout=None, network=None):
    defaults = json.loads((ROOT / "config.example.json").read_text(encoding="utf-8"))
    defaults["api"]["enabled"] = True
    defaults["stratum"]["public_url"] = ""
    # The example's node is illustrative, not an implicit migration target.
    defaults["bitcoind"]["p2p_fast_peer"] = None
    result = copy.deepcopy(defaults)
    ignored = []
    nested = any(k in source for k in defaults)

    def assign(key, value):
        section, _, name = key.partition(".")
        old = result[section][name] if name else result[section]
        if key in NULLABLE and (value is None or value == ""):
            converted = None
        elif isinstance(old, bool):
            if type(value) not in (bool, int, str) or str(value).lower() not in {"true", "false", "1", "0"}:
                raise ValueError(f"Invalid boolean: {key}")
            converted = str(value).lower() in {"true", "1"}
        elif isinstance(old, (int, float)):
            integer = key not in FLOATS
            try:
                if isinstance(value, bool):
                    raise ValueError()
                if integer and isinstance(value, (int, str)):
                    converted = int(value)
                else:
                    converted = float(value)
                if not math.isfinite(converted) or (integer and converted != int(converted)):
                    raise ValueError()
            except (ValueError, TypeError, OverflowError):
                raise ValueError(f"Invalid number: {key}") from None
            converted = int(converted) if integer else converted
        elif isinstance(old, list):
            if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
                raise ValueError(f"Expected a string array: {key}")
            converted = value.copy()
        else:
            if not isinstance(value, str):
                raise ValueError(f"Expected a string: {key}")
            converted = value
        if name:
            result[section][name] = converted
        else:
            result[section] = converted

    if nested:
        for key, value in source.items():
            if key.startswith("_"):
                continue
            if key not in defaults:
                ignored.append(key)
                continue
            if isinstance(defaults[key], dict):
                if not isinstance(value, dict):
                    raise ValueError(f"Expected an object: {key}")
                for name, item in value.items():
                    if name in defaults[key]:
                        assign(key + "." + name, item)
                    else:
                        ignored.append(key + "." + name)
            else:
                assign(key, value)
    else:
        values = dict(source)
        if "P2P_FAST_PEER_UUID" not in values and "p2p_fast_peer_uuid" in values:
            values["P2P_FAST_PEER_UUID"] = values.pop("p2p_fast_peer_uuid")
        if "BITCOIN_P2P_FAST_PEER" not in values and "BITCOIN_P2P_FAST_PEERS" in values:
            values["BITCOIN_P2P_FAST_PEER"] = values.pop("BITCOIN_P2P_FAST_PEERS")
        special = {"BITCOIN_RPC_PORT", "BITCOIN_ZMQ_HASHBLOCK_URL", "BITCOIN_ZMQ_HOST", "DIFFICULTY_TARGET_SHARES_PER_MINUTE", "DATABASE_PATH", "P2P_FAST_DATA_DIR", "BLOCK_SUBMIT_DATA_DIR"}
        for key, value in values.items():
            if key in FIELDS:
                assign(FIELDS[key], value)
            elif key not in special and not key.startswith("_"):
                ignored.append(key)
        if "BITCOIN_RPC_PORT" in values:
            try:
                if isinstance(values["BITCOIN_RPC_PORT"], bool):
                    raise ValueError()
                url = urllib.parse.urlsplit(result["bitcoind"]["rpc_url"])
                port = int(values["BITCOIN_RPC_PORT"])
                if not 1 <= port <= 65535:
                    raise ValueError()
                explicit_port = url.port
            except (ValueError, TypeError):
                raise ValueError("Invalid BITCOIN_RPC_URL or BITCOIN_RPC_PORT") from None
            if explicit_port is None:
                if url.username is not None or url.password is not None:
                    raise ValueError("Use BITCOIN_RPC_USER/PASSWORD instead of URL credentials")
                host = url.hostname or "127.0.0.1"
                authority = f"[{host}]" if ":" in host else host
                result["bitcoind"]["rpc_url"] = urllib.parse.urlunsplit(url._replace(netloc=f"{authority}:{port}"))
            else:
                ignored.append("BITCOIN_RPC_PORT")
        zmq = values.get("BITCOIN_ZMQ_HASHBLOCK_URL", values.get("BITCOIN_ZMQ_HOST", ""))
        result["bitcoind"]["zmq_block_urls"] = [zmq] if zmq else []
        if "DIFFICULTY_TARGET_SHARES_PER_MINUTE" in values:
            try:
                if isinstance(values["DIFFICULTY_TARGET_SHARES_PER_MINUTE"], bool):
                    raise ValueError()
                frequency = float(values["DIFFICULTY_TARGET_SHARES_PER_MINUTE"])
                if not math.isfinite(frequency) or frequency <= 0:
                    raise ValueError()
            except (ValueError, TypeError, OverflowError):
                raise ValueError("Invalid DIFFICULTY_TARGET_SHARES_PER_MINUTE") from None
            result["difficulty"]["target_time_secs"] = 60 / frequency
        directories = {str(values[k]) for k in ("P2P_FAST_DATA_DIR", "BLOCK_SUBMIT_DATA_DIR") if values.get(k)}
        if len(directories) > 1:
            raise ValueError("Separate state directories require manual consolidation")
        if directories:
            result["runtime"]["data_dir"] = directories.pop()
        elif values.get("DATABASE_PATH"):
            result["runtime"]["data_dir"] = str(Path(values["DATABASE_PATH"]).parent)
        if values.get("DATABASE_PATH"):
            # Only the parent directory is mapped; SQLite data is not migrated.
            ignored.append("DATABASE_PATH")
    if payout:
        result["coinbase"]["address"] = payout
    if network:
        result["network"] = network
    result["log_level"] = {"information": "info", "warning": "warn"}.get(str(result["log_level"]).lower(), str(result["log_level"]).lower())
    if not result["coinbase"]["address"] or result["coinbase"]["address"].upper().startswith("REPLACE_"):
        raise ValueError("A fixed payout address is required (--payout)")
    if not result["bitcoind"]["rpc_cookie_file"] and any(
            not result["bitcoind"][key] or result["bitcoind"][key].upper().startswith("REPLACE_")
            for key in ("rpc_user", "rpc_password")):
        raise ValueError("RPC credentials or a cookie file are required")
    return result, ignored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--payout")
    parser.add_argument("--network", choices=["mainnet", "testnet", "regtest"])
    parser.add_argument("--pool", type=Path, help="Validate through the pool's --check-config before writing")
    args = parser.parse_args()
    config, ignored = convert(read_source(args.source), args.payout, args.network)
    text = json.dumps(config, indent=2, ensure_ascii=False) + "\n"
    if args.pool:
        with tempfile.TemporaryDirectory(prefix="zig-pool-config-") as temporary:
            candidate = Path(temporary) / "config.local.json"
            candidate.write_text(text, encoding="utf-8")
            checked = subprocess.run([str(args.pool.resolve()), "--config", str(candidate), "--check-config"], capture_output=True)
            if checked.returncode:
                raise ValueError("Converted config failed native validation; output was not written")
    # Exclusive creation never overwrites an existing local config.
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(text)
    if ignored:
        print("Skipped settings (review separately): " + ", ".join(sorted(ignored)), file=sys.stderr)
    print("Wrote " + str(args.output))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, TypeError) as error:
        # JSON exceptions can embed a credential-bearing fragment; print only
        # the type for parse failures, otherwise messages contain setting names.
        print("Conversion failed: " + ("Invalid JSON" if isinstance(error, json.JSONDecodeError) else str(error)), file=sys.stderr)
        raise SystemExit(1)
