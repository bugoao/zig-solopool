"""Linux Docker: non-root startup, real Core mining, SIGTERM and state recovery."""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import secrets
import subprocess
import urllib.request
from pathlib import Path

from integration import Core, ROOT, Miner, submit_share_after_confirmation, until
from matrix_support import Evidence


def docker(*arguments):
    return subprocess.run(["docker", *map(str, arguments)], check=True, capture_output=True,
                          text=True, timeout=90).stdout.strip()


def run(args):
    if platform.system() != "Linux":
        raise RuntimeError("Docker host-network runtime validation requires Linux")
    evidence = Evidence("docker-runtime", args.pool, {"image": args.image, "platform": platform.system()})
    name = "zig-solopool-test-" + secrets.token_hex(6)
    core = miner = None
    created = False
    try:
        core = Core(evidence.directory, args.bitcoind)
        config = core.config()
        config["log_level"] = "warn"
        config["runtime"] = {"data_dir": "/data", "stats_interval_secs": 86400}
        config_path = evidence.directory / "config.local.json"
        config_path.write_text(json.dumps(config), encoding="utf-8")
        config_path.chmod(0o644)
        data = evidence.directory / "pool-data"
        data.mkdir()
        # Only this empty disposable test directory is writable by image UID 10001.
        data.chmod(0o777)
        api = f"http://127.0.0.1:{config['api']['listen_port']}"

        def public(path):
            with urllib.request.urlopen(api + path, timeout=4) as response:
                return json.load(response)

        user = docker("image", "inspect", "--format", "{{.Config.User}}", args.image)
        assert user and user not in {"0", "root", "0:0"}, "Container must run as a non-root user"
        uid = int(docker("run", "--rm", "--entrypoint", "id", args.image, "-u"))
        assert uid != 0, "Container runtime UID must be non-root"
        image_hash = docker("run", "--rm", "--entrypoint", "sha256sum", args.image,
                            "/usr/local/bin/zig-solopool").split()[0]
        assert image_hash == hashlib.sha256(args.pool.read_bytes()).hexdigest()
        evidence.check("image_runs_non_root_and_contains_the_verified_linux_binary", {"user": user, "uid": uid, "sha256": image_hash})
        created = True
        docker("run", "-d", "--name", name, "--network", "host",
               "--mount", f"type=bind,src={config_path},dst=/etc/zig-solopool/config.json,readonly",
               "--mount", f"type=bind,src={data},dst=/data",
               "--health-cmd", f"curl -fsS {api}/readyz || exit 1", "--health-interval", "1s",
               "--health-timeout", "2s", "--health-start-period", "1s", args.image)
        until(lambda: public("/readyz")["ready"], description="container readiness")
        until(lambda: docker("inspect", "--format", "{{.State.Health.Status}}", name) == "healthy",
              description="container healthcheck")
        evidence.check("container_starts_with_mounted_config_and_passes_healthcheck")

        miner = Miner(config["stratum"]["listen_port"], core.payout + ".docker-test")
        job = miner.initialize()
        fields, found_hash, _, _ = miner.solve(job)
        assert miner.request("mining.submit", fields)["result"] is True
        until(lambda: core.rpc("getbestblockhash") == found_hash, description="Core accepts container-mined block")
        until(lambda: public("/api/stats")["totals"]["blocks_accepted"] == 1,
              description="container records accepted block")
        for path in ("/api/workers", "/api/shares", "/api/blocks"):
            rows = public(path)
            assert rows and core.payout not in json.dumps(rows)
            assert all(not {"name", "worker", "sessionId", "peer", "ip"}.intersection(row) for row in rows)
        evidence.check("container_stratum_block_is_accepted_by_core_and_public_identity_is_private")
        submit_share_after_confirmation(miner, found_hash, data)
        docker("stop", "--time", "20", name)
        assert docker("inspect", "--format", "{{.State.ExitCode}}", name) == "0"
        miner.socket.settimeout(3)
        while miner.socket.recv(65536):
            pass
        miner.close()
        miner = None
        saved = json.loads((data / "stats.json").read_text(encoding="utf-8"))
        assert saved["totals"]["accepted"] == 2 and saved["totals"]["blocks_accepted"] == 1
        evidence.check("docker_sigterm_closes_live_miner_and_persists_final_statistics")

        docker("start", name)
        until(lambda: public("/readyz")["ready"], description="restarted container readiness")
        restored = public("/api/stats")
        assert restored["connections"] == 0 and restored["totals"]["blocks_accepted"] == 1
        assert restored["totals"]["accepted"] == 2
        assert all(not row["active"] for row in public("/api/workers?all=1"))
        docker("stop", "--time", "20", name)
        assert docker("inspect", "--format", "{{.State.ExitCode}}", name) == "0"
        evidence.check("same_container_recovers_mounted_state_without_double_counting")
        return evidence.finish()
    except BaseException as error:
        if created:
            try:
                logs = subprocess.run(["docker", "logs", name], capture_output=True, text=True, timeout=15)
                (evidence.directory / "container.log").write_text(logs.stdout + logs.stderr, encoding="utf-8")
            except (OSError, subprocess.TimeoutExpired):
                pass
        return evidence.finish(error)
    finally:
        if miner:
            miner.close()
        if created:
            subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=45)
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="zig-solopool:ci")
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/linux/bin/zig-solopool")
    parser.add_argument("--bitcoind", type=Path, required=True)
    options = parser.parse_args()
    options.pool, options.bitcoind = options.pool.resolve(), options.bitcoind.resolve()
    raise SystemExit(0 if run(options) else 1)
