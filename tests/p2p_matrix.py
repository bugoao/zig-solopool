"""Real-Core IPv4/IPv6, peer fault, discovery and persisted policy matrix."""
from __future__ import annotations
import argparse
import json
import struct
import subprocess
import time
import urllib.error
from pathlib import Path
from integration import Core, Pool, ROOT, until
from matrix_support import Evidence
from p2p_harness import PeerServer, addr_payload
from protocol_harness import witness_coinbase


def rejects(operation):
    try:
        operation()
    except urllib.error.HTTPError as error:
        assert 400 <= error.code < 600
        return
    raise AssertionError("invalid mutation unexpectedly succeeded")


def label(value):
    return bytes(value["data"][:value["len"]]).decode()


def invalid_snapshots(args, core, evidence, original):
    work = evidence.directory / "invalid-persisted-state"
    work.mkdir(exist_ok=True)
    config = core.config()
    config["runtime"] = {"data_dir": str(work)}
    config["p2p"].update(regtest_discovery=True, discovery_seeds=["127.0.0.1:1"])
    path = work / "config.local.json"
    path.write_text(json.dumps(config))
    state_path = work / "p2p-fast-addresses.json"
    for name in ("version", "label_length", "duplicate_record"):
        broken = json.loads(original)
        if name == "version": broken["version"] = 999
        elif name == "label_length": broken["records"][0]["peer"] = "x" * 257
        else: broken["records"].append(broken["records"][0])
        state_path.write_text(json.dumps(broken))
        result = subprocess.run([str(args.pool.resolve()), "--config", str(path), "--run-for", "3"], capture_output=True, timeout=15)
        assert result.returncode != 0 and b"InvalidPeerState" in result.stderr, result.stderr[-1000:]
        assert json.loads(state_path.read_text()) == broken
        core.drain_longpolls()
        evidence.check("persisted_" + name + "_fails_closed")

    state_path.write_text(original)
    address_path = work / "p2p-fast-auto.json"
    for name in ("candidate_scope", "candidate_limit"):
        candidates = ["8.8.8.8:18444"]
        if name == "candidate_limit": candidates *= 4097
        address_path.write_text(json.dumps(candidates))
        result = subprocess.run([str(args.pool.resolve()), "--config", str(path), "--run-for", "3"], capture_output=True, timeout=15)
        assert result.returncode == 0, result.stderr[-1000:]
        assert json.loads(address_path.read_text()) == []
        core.drain_longpolls()
        evidence.check("persisted_" + name + "_cache_sanitized")


def run(args):
    evidence = Evidence("p2p-persistence" if args.persisted_state else "p2p-complement" if args.fault_complement else "p2p-matrix", args.pool)
    core = pool = peer = seed = None
    try:
        core = Core(evidence.directory, args.bitcoind, ipv6=True)
        for name, overrides in (("no_seeds", {}), ("dns_seed", {"discovery_seeds": ["localhost:18444"]}),
                                ("public_seed", {"discovery_seeds": ["8.8.8.8:8333"]})):
            invalid = core.config()
            invalid["p2p"].update(regtest_discovery=True, **overrides)
            path = evidence.directory / ("invalid-" + name + ".json")
            path.write_text(json.dumps(invalid))
            result = subprocess.run([str(args.pool.resolve()), "--config", str(path), "--check-config"], capture_output=True, timeout=10)
            assert result.returncode != 0 and b"InvalidRegtestDiscovery" in result.stderr
        evidence.check("regtest_discovery_requires_explicit_numeric_loopback_seeds")
        if args.persisted_state:
            invalid_snapshots(args, core, evidence, args.persisted_state.read_text())
            return evidence.finish()
        if not args.fault_complement:
            config = core.config()
            config["p2p"]["enabled"] = True
            config["bitcoind"]["p2p_fast_peer"] = f"[::1]:{core.p2p_port}"
            pool = Pool(args.pool, evidence.directory / "core-ipv6", config, duration=60, console_control=True)
            until(lambda: any(p["isActive"] and p["peer"].startswith("[::1]") for p in pool.manage("peers")), description="Core IPv6 P2P handshake")
            assert any(p["addrbind"].startswith("[::1]") and "ZigSolo" in p["subver"] for p in core.rpc("getpeerinfo"))
            miner, job = pool.miner()
            fields, block_hash, _, _ = miner.solve(job)
            assert miner.request("mining.submit", fields)["result"] is True
            until(lambda: core.rpc("getbestblockhash") == block_hash, description="IPv6-connected pool block accepted")
            miner.close()
            pool.stop(); pool.close(); pool = None
            core.drain_longpolls()
            evidence.check("real_core_ipv6_handshake_and_mined_block")

        faults = {
            "bad_magic": "P2pMagicMismatch", "bad_checksum": "P2pChecksumMismatch",
            "command_padding": "InvalidP2pCommand", "oversized": "InvalidP2pMessage",
            "verack_first": "InvalidHandshake", "duplicate_version": "InvalidPeerVersion",
            "old_version": "InvalidPeerVersion", "bad_ping": "InvalidPing",
            "bad_headers": "NonCanonicalCompactSize", "truncated_inv": "Truncated",
            "truncated_compact": "IgnoredCompactBody", "handshake_stall": "P2pHandshakeTimeout",
        }
        fault_cases = [(number % 2, fault, expected) for number, (fault, expected) in enumerate(faults.items())]
        complement = [(1 - number % 2, fault, expected) for number, (fault, expected) in enumerate(faults.items())]
        fault_cases = complement if args.fault_complement else fault_cases + complement
        for ipv6, fault, expected in fault_cases:
            peer = PeerServer("::1" if ipv6 else "127.0.0.1", fault=fault)
            config = core.config()
            config["p2p"]["enabled"] = True
            config["bitcoind"]["p2p_fast_peer"] = peer.endpoint
            pool = Pool(args.pool, evidence.directory / (fault + ("-v6" if ipv6 else "-v4")), config, duration=90, console_control=True)
            if expected == "IgnoredCompactBody":
                until(lambda: any(p["isActive"] for p in pool.manage("peers")), description="peer handshake before truncated compact body")
                assert peer.pong_received.wait(5), "truncated compact body prevented the following ping from being handled"
                status = next(p for p in pool.manage("peers") if p["peer"] == peer.endpoint)
                assert status["state"] == "ready" and not status["lastError"], status
                pool.stop(); pool.close(); pool = None
                peer.close(); peer = None
                core.drain_longpolls()
                evidence.check("fast_header_only_discards_unchecked_compact_body")
                continue
            until(lambda: any(p["lastError"] == expected for p in pool.manage("peers")), timeout=25, description=fault)
            assert pool.get("/readyz")["ready"]
            peer.fault = None
            until(lambda: any(p["isActive"] and p["connectionCount"] >= 2 for p in pool.manage("peers")), timeout=10, description=fault + " reconnect")
            pool.stop(); pool.close(); pool = None
            peer.close(); peer = None
            core.drain_longpolls()
            evidence.check("reject_and_reconnect_" + fault, {"error": expected, "transport": "IPv6" if ipv6 else "IPv4"})

        now = int(time.time())
        good = addr_payload([("127.0.0.1", core.p2p_port, now, 1033)])
        malformed = [
            ("addr", good[:-1], "Truncated"), ("addr", good + b"x", "TrailingBytes"),
            ("addr", b"\xfd\x01\0", "NonCanonicalCompactSize"),
            ("addr", b"\xfd\xe9\x03", "TooManyAddresses"),
            ("addrv2", b"\x01" + struct.pack("<I", now) + b"\x09\x01\x05" + bytes(5) + b"\x20\x8d", "InvalidAddressLength"),
            ("addrv2", b"\x01" + struct.pack("<I", now) + b"\x09\x02\xfd\x01\x02", "InvalidAddressLength"),
        ]
        malformed_cases = [(ipv6, number, entry) for ipv6 in ((True,) if args.fault_complement else (False, True)) for number, entry in enumerate(malformed)]
        for ipv6, number, (command, payload, expected) in malformed_cases:
            seed = PeerServer(host="::1" if ipv6 else "127.0.0.1", address_command=command, addresses=payload)
            config = core.config()
            config["p2p"].update(enabled=True, auto_enabled=True, regtest_discovery=True, discovery_seeds=[seed.endpoint])
            pool = Pool(args.pool, evidence.directory / f"discovery-invalid-{number}-v{6 if ipv6 else 4}", config, duration=60, console_control=True)
            status = until(lambda: (s if (s := pool.manage("auto"))["lastError"] == expected else None), description=expected)
            assert status["candidatePeers"] == 0 and not pool.manage("peers")
            pool.stop(); pool.close(); pool = None
            seed.close(); seed = None
            core.drain_longpolls()
            evidence.check(f"discovery_rejects_entire_{command}_{number}", {"error": expected, "transport": "IPv6" if ipv6 else "IPv4"})

        if args.fault_complement:
            return evidence.finish()

        for v2 in (False, True):
            peer = PeerServer()
            host, port = peer.listener.getsockname()[:2]
            records = [(host, port, now - 1, 1033), (host, port, now, 1033),
                       ("::1", core.p2p_port, now, 1033), ("8.8.8.8", 8333, now, 1033),
                       ("127.0.0.2", 10001, now, 1), ("127.0.0.3", 0, now, 1033),
                       ("127.0.0.4", 10002, now - 31 * 86400, 1033)]
            seed = PeerServer(address_command="addrv2" if v2 else "addr", addresses=addr_payload(records, v2))
            config = core.config()
            config["p2p"].update(enabled=True, auto_enabled=True, target_peers=2, enable_ipv6=False,
                                 inactive_hours=1, fixed_inactive_hours=1, regtest_discovery=True, discovery_seeds=[seed.endpoint])
            config["bitcoind"]["p2p_fast_peer"] = f"127.0.0.1:{core.p2p_port}"
            work = evidence.directory / ("policy-addrv2" if v2 else "policy-addr")
            pool = Pool(args.pool, work, config, duration=180, console_control=True)
            until(lambda: pool.manage("auto")["discovery"]["completedMs"] > 0, description="deduplicated scoped discovery")
            until(lambda: any(p["peer"] == peer.endpoint and p["isAuto"] and p["isActive"] for p in pool.manage("peers")), description="automatic candidate")
            assert not any(p["peer"].startswith("[::1]") for p in pool.manage("peers"))
            pool.manage("auto", "PUT", {"enableIpv6": True})
            pool.manage("auto/discovery", "POST")
            until(lambda: any(p["peer"].startswith("[::1]") and p["isAuto"] and p["isActive"] for p in pool.manage("peers")), description="IPv6 opt-in auto connection")
            evidence.check(("addrv2" if v2 else "addr") + "_dedup_scope_services_age_ipv6_toggle")

            miner, job = pool.miner()
            _, block_hash, coinbase, header = miner.solve(job)
            peer.send("headers", b"\x01" + header + b"\0")
            until(lambda: any(p["peer"] == peer.endpoint and p["isManaged"] and p["fastBlockCount"] >= 1 for p in pool.manage("peers")), description="winner promoted")
            assert core.rpc("submitblock", (header + b"\x01" + witness_coinbase(coinbase)).hex()) is None
            until(lambda: core.rpc("getbestblockhash") == block_hash, description="announced header block accepted by Core")
            miner.close()
            fixed_before = pool.manage("peers/export")
            rejects(lambda: pool.manage("peers", "DELETE", {"peer": config["bitcoind"]["p2p_fast_peer"]}))
            pool.manage("peers/import", "POST", [peer.endpoint, peer.endpoint])
            assert pool.manage("peers/export").count(peer.endpoint) == 1
            rejects(lambda: pool.manage("peers/import", "POST", [f"127.0.0.1:{10000 + i}" for i in range(129)]))
            assert pool.manage("peers/export") == fixed_before
            temp = work / "data/p2p-fast-addresses.json.tmp"
            temp.mkdir()
            try:
                rejects(lambda: pool.manage("peers", "DELETE", {"peer": peer.endpoint}))
                assert pool.manage("peers/export") == fixed_before
            finally:
                temp.rmdir()
            evidence.check(("addrv2" if v2 else "addr") + "_winner_promotion_configured_protection_import_limits_commit_rollback")
            pool.stop(); pool.close(); pool = None
            core.drain_longpolls()

            state_path = work / "data/p2p-fast-addresses.json"
            state = json.loads(state_path.read_text())
            old = int(time.time() * 1000) - 2 * 3600000
            for record in state["records"]:
                record.update(last_win=old, fixed_since=old, selected=old)
            state_path.write_text(json.dumps(state))
            pool = Pool(args.pool, work, config, duration=90, console_control=True)
            until(lambda: pool.manage("auto")["blacklistedPeers"] == 2, description="aged fixed and auto expire")
            remaining = pool.manage("peers")
            assert len(remaining) == 1 and remaining[0]["isConfigured"]
            assert not any(p["isAuto"] for p in remaining)
            pool.manage("auto", "PUT", {"enabled": False})
            assert len(pool.manage("peers")) == 1
            pool.manage("auto/blacklist", "DELETE")
            pool.manage("auto", "PUT", {"enabled": True})
            pool.manage("auto/discovery", "POST")
            until(lambda: sum(p["isAuto"] for p in pool.manage("peers")) == 2, description="blacklist cleared and candidates reselected")
            evidence.check(("addrv2" if v2 else "addr") + "_restart_expiry_blacklist_exhaustion_disable_and_reselection", {"aging": "offline persisted timestamps; real policy clock"})
            pool.stop(); pool.close(); pool = None
            peer.close(); peer = None
            seed.close(); seed = None
            core.drain_longpolls()
        invalid_snapshots(args, core, evidence, state_path.read_text())
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        if pool: pool.close()
        if peer: peer.close()
        if seed: seed.close()
        if core: core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--persisted-state", type=Path, help="Run only config/state boundaries using a previous isolated snapshot")
    parser.add_argument("--fault-complement", action="store_true", help="Run the other transport half of the initial partitioned fault matrix")
    raise SystemExit(0 if run(parser.parse_args()) else 1)
