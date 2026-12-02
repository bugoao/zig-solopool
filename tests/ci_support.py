"""Verify CI receipts exclude configs, wallets, state and development sessions."""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("ci", ROOT / "scripts/ci.py")
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


class CollectionTests(unittest.TestCase):
    def test_allowlist_excludes_credentials_and_private_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            files = {
                "regtest-case/result.json": '{"status":"passed"}',
                "rpc-readiness-case/result.json": '{"status":"passed"}',
                "proxy-auth-case/result.json": '{"status":"passed"}',
                "fanout-latest.json": '{"status":"passed"}',
                "stratum-io-case/result.json": '{"status":"passed"}',
                "stratum-recovery-case/result.json": '{"status":"passed"}',
                "logging-case/result.json": '{"status":"passed"}',
                "docker-runtime-case/result.json": '{"status":"passed"}',
                "extranonce-case/result.json": '{"status":"passed"}',
                "state-compat-case/result.json": '{"status":"passed"}',
                "config-conversion-case.json": '{"status":"passed"}',
                "ci-logs/unit.log": "public CI test log",
                "regtest-case/config.local.json": "PRIVATE_CREDENTIALS",
                "stratum-recovery-case/config.local.json": "PRIVATE_CREDENTIALS",
                "rpc-readiness-case/pool/config.local.json": "PRIVATE_CREDENTIALS",
                "proxy-auth-case/invalid-origin-0.local.json": "PRIVATE_CREDENTIALS",
                "regtest-case/data/stats.json": "PRIVATE_STATE",
                "regtest-case/bitcoin/regtest/wallets/wallet.dat": "PRIVATE_WALLET",
                "dev-latest.json": "PRIVATE_SESSION",
                "dev-case/result.json": "PRIVATE_SESSION",
                "other/result.json": "PRIVATE_CREDENTIALS",
            }
            for relative, text in files.items():
                path = root / "artifacts" / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
            old_root = ci.ROOT
            ci.ROOT = root
            try:
                destination = root / "artifacts/ci-evidence"
                ci.collect(destination)
                manifest = json.loads((destination / "manifest.json").read_text())
                self.assertEqual(len(manifest["files"]), 12)
                self.assertFalse(any("PRIVATE_" in path.read_text() for path in destination.rglob("*") if path.is_file()))
                ci.collect(destination)
                self.assertEqual(len(json.loads((destination / "manifest.json").read_text())["files"]), 12)
            finally:
                ci.ROOT = old_root


if __name__ == "__main__": unittest.main(verbosity=2)
