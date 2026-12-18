"""Configuration migration regressions, including the native --check-config gate."""
from __future__ import annotations

import argparse
import importlib.util
import json
import secrets
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/convert-config.py"
spec = importlib.util.spec_from_file_location("convert_config", SCRIPT)
converter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(converter)
POOL = ROOT / "zig-out/release-fast/bin/zig-solopool.exe"
PAYOUT = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"  # Test vector only.


class ConversionTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="zig-conversion-test-")
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)

    def source(self, name, content):
        path = self.directory / name
        path.write_text(content, encoding="utf-8")
        return path

    def environment(self, **changes):
        return {"BITCOIN_RPC_USER": "test-user", "BITCOIN_RPC_PASSWORD": "test-only-password", **changes}

    def invoke(self, source, destination=None, *options):
        output = destination or self.directory / "output.json"
        result = subprocess.run([sys.executable, str(SCRIPT), str(source), str(output),
                                 "--pool", str(POOL), *options], capture_output=True, text=True)
        return result, output

    def test_environment_json_and_native_validation(self):
        source = self.source("old.json", json.dumps(self.environment(
            BITCOIN_RPC_URL="http://127.0.0.1", BITCOIN_RPC_PORT="18443",
            DIFFICULTY_DEFAULT="1.25", DIFFICULTY_MAX="100.5", EXTRANONCE1_BYTES="8",
            DIFFICULTY_TARGET_SHARES_PER_MINUTE="12", STRATUM_HOST="0.0.0.0")))
        result, output = self.invoke(source, None, "--payout", PAYOUT)
        self.assertEqual(result.returncode, 0, result.stderr)
        config = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(config["difficulty"]["default"], 1.25)
        self.assertEqual(config["difficulty"]["max"], 100.5)
        self.assertEqual(config["difficulty"]["target_time_secs"], 5)
        self.assertEqual(config["bitcoind"]["rpc_url"], "http://127.0.0.1:18443")
        self.assertEqual(config["stratum"]["extranonce1_size"], 8)
        self.assertIsNone(config["bitcoind"]["p2p_fast_peer"])

    def test_public_origin_conversion_and_native_validation(self):
        source = self.source("origin.json", json.dumps(self.environment(API_PUBLIC_ORIGIN="https://pool.example:8443")))
        result, output = self.invoke(source, None, "--payout", PAYOUT)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(output.read_text())["api"]["public_origin"], "https://pool.example:8443")
        config, _ = converter.convert(self.environment(API_PUBLIC_ORIGIN=""), PAYOUT)
        self.assertIsNone(config["api"]["public_origin"])
        source = self.source("invalid-origin.json", json.dumps(self.environment(API_PUBLIC_ORIGIN="https://pool.example/path")))
        result, output = self.invoke(source, self.directory / "invalid-output.json", "--payout", PAYOUT)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())
        self.assertIn("native validation", result.stderr)

    def test_nested_json_arrays_boolean_and_unknown_names(self):
        source = self.source("nested.json", json.dumps({
            "log_level": "Information", "coinbase": {"address": PAYOUT},
            "bitcoind": {"rpc_user": "user", "rpc_password": "password", "zmq_block_urls": ["tcp://127.0.0.1:28332"]},
            "api": {"enabled": False}, "p2p": {"enabled": False},
            "runtime": {"stats_interval_secs": 10, "removed_key": "SECRET_VALUE"}}))
        result, output = self.invoke(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        config = json.loads(output.read_text(encoding="utf-8"))
        self.assertFalse(config["api"]["enabled"])
        self.assertFalse(config["p2p"]["enabled"])
        self.assertEqual(config["log_level"], "info")
        self.assertIn("runtime.removed_key", result.stderr)
        self.assertNotIn("SECRET_VALUE", result.stdout + result.stderr)

    def test_dotenv_bom_quotes_hashes_unicode_and_cookie(self):
        source = self.source("input.env", '\ufeffexport BITCOIN_RPC_COOKIEFILE="C:/test/cookie"\n'
                             "POOL_IDENTIFIER='测试 # text' # comment\nSTRATUM_PORT=3334 # comment\n")
        result, output = self.invoke(source, None, "--payout", PAYOUT)
        self.assertEqual(result.returncode, 0, result.stderr)
        config = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(config["coinbase"]["message"], "测试 # text")
        self.assertEqual(config["stratum"]["listen_port"], 3334)

    def test_alias_precedence_including_empty(self):
        config, ignored = converter.convert(self.environment(
            BITCOIN_P2P_FAST_PEER="", BITCOIN_P2P_FAST_PEERS="127.0.0.1:8333",
            P2P_FAST_PEER_UUID="", p2p_fast_peer_uuid="11111111-1111-4111-8111-111111111111"), PAYOUT)
        self.assertIsNone(config["bitcoind"]["p2p_fast_peer"])
        self.assertIsNone(config["api"]["p2p_fast_peer_uuid"])
        self.assertIn("BITCOIN_P2P_FAST_PEERS", ignored)

    def test_obsolete_connection_limit_is_removed_during_migration(self):
        source = self.source("connection-limit.json", json.dumps({
            "coinbase": {"address": PAYOUT},
            "bitcoind": {"rpc_user": "user", "rpc_password": "password"},
            "stratum": {"extranonce1_size": 1, "max_connections": 1000000}}))
        result, output = self.invoke(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        config = json.loads(output.read_text(encoding="utf-8"))
        self.assertNotIn("max_connections", config["stratum"])
        self.assertEqual(config["stratum"]["extranonce1_size"], 1)
        self.assertIn("stratum.max_connections", result.stderr)

    def test_obsolete_fast_timeout_is_ignored_on_upgrade(self):
        old_config = {
            "coinbase": {"address": PAYOUT},
            "bitcoind": {"rpc_user": "user", "rpc_password": "password", "p2p_fast_job_timeout_ms": 0},
        }
        source = self.source("fast-timeout.json", json.dumps(old_config))
        result = subprocess.run([str(POOL), "--check-config", "--config", str(source)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        converted, ignored = converter.convert(old_config)
        self.assertNotIn("p2p_fast_job_timeout_ms", converted["bitcoind"])
        self.assertIn("bitcoind.p2p_fast_job_timeout_ms", ignored)
        converted, ignored = converter.convert(self.environment(BITCOIN_P2P_FAST_JOB_TIMEOUT_MS=0), PAYOUT)
        self.assertNotIn("p2p_fast_job_timeout_ms", converted["bitcoind"])
        self.assertIn("BITCOIN_P2P_FAST_JOB_TIMEOUT_MS", ignored)

        old_config["bitcoind"]["rpc_timout_ms"] = 3000
        source.write_text(json.dumps(old_config), encoding="utf-8")
        result = subprocess.run([str(POOL), "--check-config", "--config", str(source)],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("UnknownField", result.stdout + result.stderr)

    def test_ipv6_rpc_port_and_explicit_port_precedence(self):
        config, _ = converter.convert(self.environment(BITCOIN_RPC_URL="http://[::1]", BITCOIN_RPC_PORT="18443"), PAYOUT)
        self.assertEqual(config["bitcoind"]["rpc_url"], "http://[::1]:18443")
        config, ignored = converter.convert(self.environment(BITCOIN_RPC_URL="http://localhost:8332", BITCOIN_RPC_PORT="18443"), PAYOUT)
        self.assertEqual(config["bitcoind"]["rpc_url"], "http://localhost:8332")
        self.assertIn("BITCOIN_RPC_PORT", ignored)

    def test_missing_payout_or_credentials(self):
        with self.assertRaises(ValueError):
            converter.convert(self.environment())
        with self.assertRaises(ValueError):
            converter.convert({}, PAYOUT)
        with self.assertRaises(ValueError):
            converter.convert(self.environment(BITCOIN_RPC_PASSWORD="REPLACE_PASSWORD"), PAYOUT)

    def test_duplicate_json_and_dotenv_keys(self):
        for name, content in (("duplicate.json", '{"NETWORK":"mainnet","NETWORK":"regtest"}'),
                              ("duplicate.env", "NETWORK=mainnet\nNETWORK=regtest\n")):
            with self.subTest(name=name), self.assertRaises(ValueError):
                converter.read_source(self.source(name, content))

    def test_rejects_nonfinite_fractional_integer_and_boolean_numbers(self):
        for value in ("NaN", "Infinity", "1.5", True, ""):
            with self.subTest(value=value), self.assertRaises(ValueError):
                converter.convert(self.environment(STRATUM_PORT=value), PAYOUT)
        for value in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                converter.convert(self.environment(DIFFICULTY_DEFAULT=value), PAYOUT)

    def test_zero_and_boolean_special_numeric_settings_are_rejected(self):
        for key in ("BITCOIN_RPC_PORT", "DIFFICULTY_TARGET_SHARES_PER_MINUTE"):
            for value in (0, "0", False, ""):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    converter.convert(self.environment(**{key: value}), PAYOUT)
        source = self.source("zero-special-settings.json", json.dumps(self.environment(
            BITCOIN_RPC_PORT=0, DIFFICULTY_TARGET_SHARES_PER_MINUTE=0)))
        result, output = self.invoke(source, None, "--payout", PAYOUT)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())
        self.assertIn("Invalid BITCOIN_RPC_URL or BITCOIN_RPC_PORT", result.stderr)

    def test_rejects_incorrect_structural_types(self):
        for section, value in (("api", "false"), ("p2p", None), ("stratum", []),
                               ("bitcoind", {"zmq_block_urls": "tcp://localhost:28332"})):
            with self.subTest(section=section), self.assertRaises(ValueError):
                converter.convert({"coinbase": {"address": PAYOUT}, section: value})

    def test_invalid_native_config_leaves_no_output(self):
        source = self.source("input.json", json.dumps(self.environment(EXTRANONCE1_BYTES=9)))
        result, output = self.invoke(source, None, "--payout", PAYOUT)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())
        self.assertIn("native validation", result.stderr)

    def test_existing_output_is_preserved(self):
        source = self.source("input.json", json.dumps(self.environment()))
        output = self.source("output.json", "existing private configuration\n")
        result, _ = self.invoke(source, output, "--payout", PAYOUT)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(output.read_text(), "existing private configuration\n")

    def test_numeric_failures_do_not_echo_secret_values(self):
        for key in ("BITCOIN_RPC_PORT", "DIFFICULTY_TARGET_SHARES_PER_MINUTE", "STRATUM_PORT"):
            with self.subTest(key=key):
                source = self.source("input.json", json.dumps(self.environment(**{key: "SECRET_BAD_NUMBER"})))
                result, output = self.invoke(source, None, "--payout", PAYOUT)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(output.exists())
                self.assertNotIn("SECRET_BAD_NUMBER", result.stdout + result.stderr)

    def test_malformed_json_does_not_echo_credentials(self):
        source = self.source("invalid.json", '{"BITCOIN_RPC_PASSWORD": SECRET_TOKEN}')
        result, output = self.invoke(source, None, "--payout", PAYOUT)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())
        self.assertNotIn("SECRET_TOKEN", result.stdout + result.stderr)

    def test_legacy_storage_paths_and_removed_settings_are_reported(self):
        config, ignored = converter.convert(self.environment(
            DATABASE_PATH="./old-data/pool.sqlite", BITCOIN_LONGPOLL_TIMEOUT_MS=90000,
            STRATUM_PUBLIC_URL="SECRET_ENDPOINT"), PAYOUT)
        self.assertEqual(Path(config["runtime"]["data_dir"]), Path("old-data"))
        self.assertEqual(set(ignored), {"DATABASE_PATH", "BITCOIN_LONGPOLL_TIMEOUT_MS", "STRATUM_PUBLIC_URL"})
        with self.assertRaises(ValueError):
            converter.convert(self.environment(P2P_FAST_DATA_DIR="peers", BLOCK_SUBMIT_DATA_DIR="blocks"), PAYOUT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=POOL)
    args = parser.parse_args()
    POOL = args.pool.resolve()
    started = time.monotonic()
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(ConversionTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    evidence = {"status": "passed" if result.wasSuccessful() else "failed", "tests": result.testsRun,
                "failures": len(result.failures), "errors": len(result.errors),
                "native_binary": str(POOL), "duration_seconds": round(time.monotonic() - started, 3)}
    directory = ROOT / "artifacts"
    directory.mkdir(exist_ok=True)
    output = directory / ("config-conversion-" + time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(3) + ".json")
    output.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print("Evidence:", output)
    raise SystemExit(0 if result.wasSuccessful() else 1)
