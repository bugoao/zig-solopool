"""Verify CI receipts exclude configs, wallets, state and development sessions."""
import importlib.util
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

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
                "config-validation-20261219-000000.json": '{"status":"passed"}',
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
                self.assertEqual(len(manifest["files"]), 11)
                self.assertIn("config-validation-20261219-000000.json",
                              {entry["file"] for entry in manifest["files"]})
                self.assertFalse(any("PRIVATE_" in path.read_text() for path in destination.rglob("*") if path.is_file()))
                ci.collect(destination)
                self.assertEqual(len(json.loads((destination / "manifest.json").read_text())["files"]), 11)
            finally:
                ci.ROOT = old_root


class AvailablePortTests(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location("port_test_integration", ROOT / "tests/integration.py")
        self.integration = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.integration)

    def sockets(self, candidates):
        candidates = iter(candidates)
        guard = threading.Lock()
        opened = []

        def create():
            with guard:
                port = next(candidates)
                sock = mock.MagicMock()
                sock.__enter__.return_value = sock
                sock.getsockname.return_value = ("127.0.0.1", port)
                opened.append(sock)
                return sock

        return mock.Mock(socket=mock.Mock(side_effect=create)), opened

    def test_available_port_when_candidate_repeats_returns_the_next_unique_port(self):
        sockets, opened = self.sockets([41000, 41000, 41001])
        with mock.patch.object(self.integration, "socket", sockets):
            self.assertEqual(self.integration.available_port(), 41000)
            self.assertEqual(self.integration.available_port(), 41001)
        self.assertEqual(len(opened), 3)
        for sock in opened:
            sock.bind.assert_called_once_with(("127.0.0.1", 0))
            sock.__exit__.assert_called_once()

    def test_available_port_when_concurrent_candidates_repeat_returns_unique_ports(self):
        count = 16
        start = threading.Barrier(count)
        sockets, opened = self.sockets(port for port in range(42000, 42000 + count) for _ in range(2))

        def allocate(_):
            start.wait(timeout=10)
            return self.integration.available_port()

        with mock.patch.object(self.integration, "socket", sockets):
            with ThreadPoolExecutor(max_workers=count) as workers:
                ports = list(workers.map(allocate, range(count)))
        self.assertCountEqual(ports, range(42000, 42000 + count))
        for sock in opened:
            sock.__exit__.assert_called_once()

    def test_available_port_when_candidates_are_exhausted_raises_a_bounded_error(self):
        sockets, opened = self.sockets([43000] * 129)
        with mock.patch.object(self.integration, "socket", sockets):
            self.assertEqual(self.integration.available_port(), 43000)
            with self.assertRaisesRegex(RuntimeError, "unclaimed loopback port.*128 attempts"):
                self.integration.available_port()
        self.assertEqual(len(opened), 129)
        for sock in opened:
            sock.__exit__.assert_called_once()


class ProcessTreeTests(unittest.TestCase):
    def test_run_timeout_terminates_harness_descendants(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            heartbeat = root / "heartbeat"
            child_pid = root / "child.pid"
            harness = root / "spawn_child.py"
            harness.write_text(
                "import subprocess, sys, time\n"
                "from pathlib import Path\n"
                "if sys.argv[1] == 'child':\n"
                "    path = Path(sys.argv[2])\n"
                "    while True:\n"
                "        path.write_text(str(time.time_ns()))\n"
                "        time.sleep(0.05)\n"
                "else:\n"
                "    child = subprocess.Popen([sys.executable, __file__, 'child', sys.argv[2]])\n"
                "    Path(sys.argv[3]).write_text(str(child.pid))\n"
                "    time.sleep(60)\n",
                encoding="utf-8")
            old_root = ci.ROOT
            ci.ROOT = root
            pid = None
            try:
                with self.assertRaises(subprocess.TimeoutExpired):
                    ci.run([sys.executable, harness, "parent", heartbeat, child_pid],
                           "timeout-process-tree", timeout=3)
                pid = int(child_pid.read_text(encoding="utf-8"))
                first = heartbeat.read_text(encoding="utf-8")
                time.sleep(0.25)
                self.assertEqual(first, heartbeat.read_text(encoding="utf-8"),
                                 "descendant kept running after the harness timed out")
            finally:
                ci.ROOT = old_root
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGTERM)
                    except OSError:
                        pass


if __name__ == "__main__": unittest.main(verbosity=2)
