"""Pinned Windows/Linux CI setup, ordered real-Core gates, sanitized receipts."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import platform
import signal
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPORT_PREFIXES = ("regtest-", "rpc-readiness-", "proxy-auth-", "extended-", "extranonce-", "shutdown-", "zmtp-", "p2p-", "mask-", "fanout-", "stratum-io-", "stratum-recovery-", "submit-recovery-", "logging-", "state-compat-", "large-mempool-", "docker-runtime-", "browser-")


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""): value.update(block)
    return value.hexdigest()


def tool(kind):
    system = "windows" if os.name == "nt" else "linux" if sys.platform.startswith("linux") else None
    if not system or platform.machine().lower() not in {"amd64", "x86_64"}:
        raise RuntimeError("CI installers support Windows/Linux x86_64")
    suffix = ".exe" if system == "windows" else ""
    if kind == "zig":
        metadata = json.loads((ROOT / "docs/toolchain.json").read_text(encoding="utf-8-sig"))
        entry = metadata["x86_64-" + system]
        url, expected = entry["tarball"], entry["shasum"]
        home = ROOT / "tools/latest" / ("zig-x86_64-" + system + "-" + metadata["version"])
        executable = home / ("zig" + suffix)
        version_args = ["version"]
        version = metadata["version"]
    else:
        metadata = json.loads((ROOT / "docs/ci-toolchains.json").read_text(encoding="utf-8"))["bitcoin"]
        entry = metadata["x86_64-" + system]
        url, expected = entry["url"], entry["sha256"]
        home = ROOT / "tools/ci" / ("bitcoin-" + metadata["version"])
        executable = home / "bin" / ("bitcoind" + suffix)
        version_args = ["--version"]
        version = "version v" + metadata["version"]
    if not executable.exists():
        downloads = ROOT / "tools/downloads"
        downloads.mkdir(parents=True, exist_ok=True)
        archive = downloads / url.rsplit("/", 1)[1]
        if not archive.exists() or digest(archive) != expected:
            temporary = archive.with_suffix(archive.suffix + ".download")
            print("Downloading pinned", kind, flush=True)
            with urllib.request.urlopen(url, timeout=60) as response, temporary.open("wb") as output:
                shutil.copyfileobj(response, output)
            if digest(temporary) != expected:
                temporary.unlink()
                raise RuntimeError(kind + " archive SHA256 mismatch")
            temporary.replace(archive)
        # Only archives matching the pinned official SHA256 reach extraction.
        home.parent.mkdir(parents=True, exist_ok=True)
        shutil.unpack_archive(str(archive), str(home.parent))
    result = subprocess.run([str(executable), *version_args], capture_output=True, text=True, check=True)
    if version not in result.stdout:
        raise RuntimeError("Unexpected " + kind + " version")
    return executable


def run(command, name, timeout=900):
    logs = ROOT / "artifacts/ci-logs"
    logs.mkdir(parents=True, exist_ok=True)
    print("RUN", name, flush=True)
    with (logs / (name + ".log")).open("wb") as log:
        args = [str(part) for part in command]
        options = ({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt"
                   else {"start_new_session": True})
        process = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, **options)
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            _terminate_process_tree(process)
            raise
    output = (logs / (name + ".log")).read_text(encoding="utf-8", errors="replace")
    print(output[-10000:], flush=True)
    if returncode:
        raise RuntimeError(f"{name} failed with exit code {returncode}")


def _terminate_process_tree(process):
    """Stop the timed-out harness and all descendants it owns."""
    if os.name == "nt":
        try:
            subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           timeout=10, check=False)
        except (OSError, subprocess.TimeoutExpired):
            pass
        if process.poll() is None:
            try:
                process.kill()
            except OSError:
                pass
        process.wait()
        return

    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=1)
    except subprocess.TimeoutExpired:
        pass
    # The harness may have exited on SIGTERM while one of its descendants
    # ignored it, so clean up the process group even after wait() succeeds.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    if process.poll() is None:
        try:
            process.kill()
        except OSError:
            pass
    process.wait()


def collect(destination):
    source = ROOT / "artifacts"
    destination = destination.resolve()
    destination.mkdir(parents=True, exist_ok=True)
    entries = []
    for path in list(source.rglob("*.json")) + list((source / "ci-logs").glob("*.log")):
        if destination == path or destination in path.parents: continue
        relative = path.relative_to(source)
        allowed = (path.name == "result.json" and len(relative.parts) == 2 and relative.parts[0].startswith(REPORT_PREFIXES))
        allowed = allowed or (len(relative.parts) == 1 and
            ((path.name.endswith("-latest.json") and path.name.startswith(REPORT_PREFIXES)) or path.name.startswith(("config-conversion-", "deployment-"))))
        allowed = allowed or (len(relative.parts) == 2 and relative.parts[0] == "ci-logs")
        if not allowed: continue
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)
        entries.append({"file": str(relative), "sha256": digest(target)})
    (destination / "manifest.json").write_text(json.dumps({"created": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "files": entries, "excluded": ["config*.json", "bitcoin datadirs/wallets", "runtime data", "dev session metadata"]}, indent=2), encoding="utf-8")
    print("Collected", len(entries), "receipt/log files into", destination)


def main(args):
    if args.stage == "collect":
        collect(args.output or ROOT / "artifacts/ci-evidence")
        return
    zig = tool("zig")
    bitcoin = tool("bitcoin")
    if args.stage == "install":
        print("Verified", zig)
        print("Verified", bitcoin)
        return
    binary = ROOT / "zig-out/release-fast/bin" / ("zig-solopool.exe" if os.name == "nt" else "zig-solopool")
    if args.stage == "build":
        run([sys.executable, ROOT / "tests/ci_support.py"], "ci-support")
        run([zig, "fmt", "--check", "src", "build.zig"], "format")
        run([zig, "build", "test", "--summary", "all"], "unit")
        run([zig, "build"], "debug-build")
        run([zig, "build", "-Doptimize=fast", "-p", "zig-out/release-fast"], "fast-build")
        run([zig, "build", "-Dtarget=x86_64-linux-musl", "-Doptimize=fast", "-p", "zig-out/linux"], "linux-cross-build")
    elif args.stage == "protocol":
        for script in ("config_conversion", "proxy_auth", "log_output", "state_compat", "rpc_readiness", "stratum_io", "stratum_recovery", "submit_recovery", "regtest", "p2p_management", "p2p_matrix", "p2p_load", "mask_matrix", "extended", "large_mempool"):
            command = [sys.executable, ROOT / "tests" / (script + ".py"), "--pool", binary]
            if script != "config_conversion": command += ["--bitcoind", bitcoin]
            run(command, script)
    elif args.stage == "container":
        if not sys.platform.startswith("linux"):
            raise RuntimeError("Container runtime validation requires Linux")
        run(["docker", "compose", "-f", "deploy/compose.yaml", "config", "--quiet"], "container-config")
        run(["docker", "build", "-f", "deploy/Dockerfile", "-t", "zig-solopool:ci", "."], "container-build")
        run(["docker", "run", "--rm", "zig-solopool:ci", "--version"], "container-version")
        run([sys.executable, ROOT / "tests/docker_runtime.py", "--pool", ROOT / "zig-out/linux/bin/zig-solopool", "--bitcoind", bitcoin], "container-runtime")
    elif args.stage == "fanout":
        full = args.full or os.environ.get("FULL_STRESS", "").lower() == "true"
        run([sys.executable, ROOT / "tests/fanout.py", "--pool", binary, "--bitcoind", bitcoin,
             "--seconds", 120 if full else 30, "--miners", 64 if full else 16, "--slow", 8 if full else 4], "fanout", 600)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=["install", "build", "protocol", "container", "fanout", "collect"], required=True)
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--output", type=Path)
    main(parser.parse_args())
