"""Exhaustive BIP310 negotiation plus required-bit transitions on real Core."""
from __future__ import annotations
import argparse
import json
import socket
import time
from pathlib import Path
from integration import Core, Pool, ROOT, Miner, until
from matrix_support import Evidence
from protocol_harness import RpcProxy
from zmq_harness import EventPublisher

ALLOWED = 0x1fffe000


def initialize_mask(pool, requested, minimum, name):
    miner = Miner(pool.config["stratum"]["listen_port"], name)
    miner.socket.settimeout(15)
    expected = requested & ALLOWED
    enabled = expected.bit_count() >= minimum
    answer = miner.request("mining.configure", [["version-rolling"], {
        "version-rolling.mask": f"{requested:08x}", "version-rolling.min-bit-count": minimum}])
    assert answer["result"] == {"version-rolling": enabled, "version-rolling.mask": f"{expected if enabled else 0:08x}"}
    miner.mask, miner.rolling = (expected if enabled else 0), enabled
    subscribed = miner.request("mining.subscribe", ["MaskMatrix/1.0"])["result"]
    miner.ex1, miner.ex2_size = bytes.fromhex(subscribed[1]), subscribed[2]
    assert miner.request("mining.authorize", [name, "x"])["result"] is True
    return miner, miner.wait_job()


def run(args):
    evidence = Evidence("mask-transitions" if args.transitions_only else "mask-matrix", args.pool,
                        {"wire_mask_subsets": 0 if args.transitions_only else 65536, "native_minimum_count_matrix": "65536 x 33"})
    core = pool = proxy = publisher = None
    miners = []
    try:
        core = Core(evidence.directory, args.bitcoind)
        proxy = RpcProxy(core.rpc)
        publisher = EventPublisher()
        state = {"required": 0}
        def transform(result):
            result = dict(result)
            result["vbrequired"] = state["required"]
            result["version"] |= state["required"]
            return result
        proxy.template_transform = transform
        config = core.config()
        config["bitcoind"].update(rpc_url=f"http://127.0.0.1:{proxy.port}", zmq_block_urls=[publisher.url])
        config["stratum"].update(idle_timeout_secs=0, send_queue_capacity=1024)
        config["difficulty"]["retarget_share_burst"] = 65535
        config["runtime"] = {"keep_old_jobs": 32, "max_retired_jobs": 32}
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=900, console_control=True)
        mixed = Miner(config["stratum"]["listen_port"], "mixed-extensions")
        try:
            extensions = ["minimum-difficulty", "version-rolling", "subscribe-extranonce", "unknown"]
            result = mixed.request("mining.configure", [extensions, {"version-rolling.mask": "00002000"}])
            assert result["result"] == {"minimum-difficulty": False, "version-rolling": True,
                                        "version-rolling.mask": "00002000", "subscribe-extranonce": False,
                                        "unknown": False}, result
            assert mixed.request("mining.configure", [["unknown"], {}])["result"] == {"unknown": False}
            assert mixed.request("mining.configure", [[], {}])["result"] == {}
            for bad in (None, "", 1):
                assert mixed.request("mining.configure", [[bad], {}])["error"][0] == 20
        finally:
            mixed.close()
        evidence.check("mixed_unknown_empty_and_invalid_extension_lists")
        wire_started = time.monotonic()
        serial = 0
        with socket.create_connection(("127.0.0.1", config["stratum"]["listen_port"]), timeout=15) as stream:
            stream.settimeout(30)
            with stream.makefile("rb") as reader:
                for offset in range(0, 0 if args.transitions_only else 65536, 64):
                    batch = []
                    for dense in range(offset, offset + 64):
                        serial += 1
                        mask = dense << 13
                        batch.append(json.dumps({"id": serial, "method": "mining.configure", "params": [["version-rolling"],
                            {"version-rolling.mask": f"{mask | (~ALLOWED & 0xffffffff):08x}",
                             "version-rolling.min-bit-count": dense.bit_count()}]}).encode() + b"\n")
                    stream.sendall(b"".join(batch))
                    for dense in range(offset, offset + 64):
                        response = json.loads(reader.readline())
                        assert response["id"] == dense + 1 and response["error"] is None
                        assert response["result"] == {"version-rolling": True, "version-rolling.mask": f"{dense << 13:08x}"}
                    if (offset + 64) % 8192 == 0:
                        print(f"PASS wire mask subsets {offset + 64}/65536", flush=True)
                for count in range(0 if args.transitions_only else 17):
                    for minimum in range(33):
                        serial += 1
                        mask = ((1 << count) - 1) << 13
                        stream.sendall(json.dumps({"id": serial, "method": "mining.configure", "params": [["version-rolling"],
                            {"version-rolling.mask": f"{mask:08x}", "version-rolling.min-bit-count": minimum}]}).encode() + b"\n")
                        response = json.loads(reader.readline())
                        assert response["id"] == serial and response["error"] is None
                        assert response["result"] == {"version-rolling": minimum <= count,
                            "version-rolling.mask": f"{mask if minimum <= count else 0:08x}"}
        if not args.transitions_only:
            evidence.check("all_65536_negotiated_masks_and_561_min_bit_count_boundaries", {
                "requests": serial, "seconds": round(time.monotonic() - wire_started, 3), "outside_server_bits_stripped": True})

        requested = [0, ALLOWED, 0xffffffff, 0x15554000, 0x0aaaa000] + [1 << bit for bit in range(13, 29)]
        for number, mask in enumerate(requested):
            miner, job = initialize_mask(pool, mask, 0, f"mask-{number}")
            miners.append(miner)
            fields, _, _, _ = miner.solve(job, version_bits=miner.mask, extra_seed=number + 1, want_block=False)
            assert miner.request("mining.submit", fields)["result"] is True
            assert miner.request("mining.submit", fields)["error"][0] == 22
            invalid = fields.copy(); invalid[5] = f"{1 << 31:08x}"
            assert miner.request("mining.submit", invalid)["error"][0] == 20
        legacy, _ = pool.miner("legacy", rolling=False)
        miners.append(legacy)
        reference = miners[1]
        requirements = [1 << bit for bit in range(13, 29)] + [ALLOWED, 0x15554000, 0]
        transitions = []
        for index, required in enumerate(requirements):
            old_job = reference.jobs[-1]
            previous_mask = reference.mask
            old_fields, _, _, _ = reference.solve(old_job, extra_seed=1000 + index, want_block=False)
            legacy_fields, _, _, _ = legacy.solve(legacy.jobs[-1], extra_seed=1000 + index, want_block=False)
            before = pool.get("/api/stats")["job"]["jobId"]
            state["required"] = required
            publisher.publish(bytes.fromhex(core.rpc("getbestblockhash"))[::-1])
            snapshot = until(lambda: (j if (j := pool.get("/api/stats")["job"])["jobId"] > before else None), description="required-bit template event")
            for miner, negotiated in zip(miners[:-1], requested):
                job = miner.wait_job(job_id=snapshot["jobId"])
                expected = negotiated & ALLOWED & ~required
                assert miner.mask == expected
                assert int(job[5], 16) & required == required
                if negotiated == ALLOWED and expected != previous_mask:
                    assert miner.request("mining.submit", old_fields)["error"][0] == 21
                    assert job[8] is True
            legacy.wait_job(job_id=snapshot["jobId"])
            assert legacy.request("mining.submit", legacy_fields)["result"] is True
            current = reference.jobs[-1]
            fields, _, _, header = reference.solve(current, version_bits=reference.mask, extra_seed=2000 + index, want_block=False)
            assert int.from_bytes(header[:4], "little") & required == required
            assert reference.request("mining.submit", fields)["result"] is True
            forbidden = required & ALLOWED or 1 << 31
            invalid = fields.copy(); invalid[5] = f"{forbidden:08x}"
            assert reference.request("mining.submit", invalid)["error"][0] == 20
            transitions.append({"required": f"{required:08x}", "mask": f"{reference.mask:08x}"})
        evidence.check("required_bits_mask_notifications_clean_invalidation_and_legacy_history", {
            "miners": len(miners), "transitions": transitions,
            "template_source": "real Core GBT with explicit vbrequired/version fault transform; ZMTP event refresh"})
        fields, block_hash, _, _ = reference.solve(reference.jobs[-1], version_bits=reference.mask)
        assert reference.request("mining.submit", fields)["result"] is True
        until(lambda: core.rpc("getbestblockhash") == block_hash, description="rolled block accepted by Core")
        evidence.check("rolled_header_block_accepted_by_real_core", {"hash": block_hash})
        for miner in miners: miner.close()
        miners.clear()
        pool.stop()
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        for miner in miners: miner.close()
        if pool: pool.close()
        if publisher: publisher.close()
        if proxy: proxy.close()
        if core: core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, default=ROOT / "zig-out/release-fast/bin/zig-solopool.exe")
    parser.add_argument("--bitcoind", type=Path, default=Path(r"C:\Program Files\Bitcoin\daemon\bitcoind.exe"))
    parser.add_argument("--transitions-only", action="store_true", help="Run only the required-bit/miner/Core acceptance stage")
    raise SystemExit(0 if run(parser.parse_args()) else 1)
