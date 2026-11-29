"""Mine 10,001 independent SegWit spends through real Core and Stratum."""
from __future__ import annotations

import argparse
import json
import struct
import time
import urllib.request
from pathlib import Path

from integration import Core, Pool
from matrix_support import Evidence
from p2p_harness import compact
from regtest import until

# Public, deterministic fixture key (scalar 1, compressed, testnet/regtest WIF).
FANOUT_KEY = "cMahea7zqjxrtgAbB7LSGbcQUr1uX1ojuat9jZodMN87JcbXMTcA"
FANOUT_SCRIPT = bytes.fromhex("0014751e76e8199196d454941c45d1b3a323f1433bd6")


def batch(rpc, method, params):
    requests = [{"jsonrpc": "2.0", "id": i, "method": method, "params": value}
                for i, value in enumerate(params)]
    request = urllib.request.Request(rpc.url, json.dumps(requests).encode(),
                                     {"Authorization": rpc.auth, "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=60) as response:
        replies = sorted(json.load(response), key=lambda reply: reply["id"])
    assert len(replies) == len(requests)
    for i, reply in enumerate(replies):
        assert reply["id"] == i and not reply.get("error"), (method, reply)
    return [reply["result"] for reply in replies]


def transaction(txid, vout, script, value, outputs):
    tx_input = bytes.fromhex(txid)[::-1] + struct.pack("<IBI", vout, 0, 0xFFFFFFFF)
    tx_output = struct.pack("<Q", value) + compact(len(script)) + script
    return (b"\x02\x00\x00\x00\x01" + tx_input + compact(outputs) + tx_output * outputs + bytes(4)).hex()


def seed(core, count):
    coins = []
    while len(coins) < count:
        output_count = min(2000, count - len(coins))
        coin = next(coin for coin in core.wallet("listunspent") if coin["amount"] >= 1)
        unsigned = transaction(coin["txid"], coin["vout"], FANOUT_SCRIPT, 10_000, output_count)
        funded = core.wallet("fundrawtransaction", unsigned, {"add_inputs": False})
        signed = core.wallet("signrawtransactionwithwallet", funded["hex"])
        assert signed["complete"]
        parent, = batch(core.rpc, "sendrawtransaction", [[signed["hex"]]])
        raw = core.rpc("decoderawtransaction", signed["hex"])
        outputs = [output["n"] for output in raw["vout"] if output["scriptPubKey"]["hex"] == FANOUT_SCRIPT.hex()]
        assert len(outputs) == output_count
        core.rpc("generatetoaddress", 1, core.payout)
        coins.extend((parent, index) for index in outputs)

    # A four-byte OP_RETURN keeps the stripped transaction above Core's
    # minimum standard size and fits all 10,001 children in one block.
    data_script = b"\x6a\x04\x00\x00\x00\x00"
    txids = set()
    for offset in range(0, count, 200):
        unsigned = [[transaction(txid, vout, data_script, 0, 1), [FANOUT_KEY]] for txid, vout in coins[offset:offset + 200]]
        signed = batch(core.rpc, "signrawtransactionwithkey", unsigned)
        assert all(tx["complete"] for tx in signed)
        txids.update(batch(core.rpc, "sendrawtransaction", [[tx["hex"], 0] for tx in signed]))
    assert len(txids) == count and set(core.rpc("getrawmempool")) == txids
    return txids


def run(args):
    evidence = Evidence("large-mempool", args.pool, {"transactions": args.transactions})
    core = pool = miner = None
    try:
        core = Core(evidence.directory, args.bitcoind)
        started = time.perf_counter()
        txids = seed(core, args.transactions)
        evidence.check("confirmed_fanout_and_independent_segwit_mempool", {"seconds": round(time.perf_counter() - started, 3)})
        config = core.config()
        config["bitcoind"]["rpc_timeout_ms"] = 30_000
        started = time.perf_counter()
        pool = Pool(args.pool, evidence.directory / "pool", config, duration=180, console_control=True)
        stats = pool.get("/api/stats")
        assert stats["job"]["transactions"] == args.transactions, stats["job"]
        miner, job = pool.miner()
        fields, block_hash, _, _ = miner.solve(job)
        assert miner.request("mining.submit", fields)["result"] is True
        until(lambda: core.rpc("getbestblockhash") == block_hash, timeout=45, description="large block accepted by Core")
        block = core.rpc("getblock", block_hash, 1)
        assert set(block["tx"][1:]) == txids and len(block["tx"]) == args.transactions + 1
        assert core.rpc("getmempoolinfo")["size"] == 0
        until(lambda: pool.get("/api/stats")["totals"]["blocks_accepted"] == 1, description="large block accepted statistics")
        miner.close()
        miner = None
        pool.stop()
        data = pool.directory / "data"
        totals = json.loads((data / "stats.json").read_text())["totals"]
        assert totals["accepted"] == totals["blocks_accepted"] == 1
        assert all(not list((data / subdir).glob("*.json")) for subdir in ("pending-blocks", "failed-blocks"))
        evidence.check("stratum_submits_every_transaction_and_persists_exactly_one_accepted_block", {
            "hash": block_hash, "transactions": len(block["tx"]), "weight": block["weight"],
            "seconds_from_pool_start": round(time.perf_counter() - started, 3),
        })
        return evidence.finish()
    except BaseException as error:
        return evidence.finish(error)
    finally:
        if miner:
            miner.close()
        if pool:
            pool.close()
        if core:
            core.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--bitcoind", type=Path, required=True)
    parser.add_argument("--transactions", type=int, default=10_001, metavar="1..10001")
    options = parser.parse_args()
    if not 1 <= options.transactions <= 10_001:
        parser.error("--transactions must be between 1 and 10001")
    raise SystemExit(0 if run(options) else 1)
