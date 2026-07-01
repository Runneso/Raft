import argparse
import asyncio
import csv
import json
import os
import random
import time

HEADER = [
    "part", "scenario", "liveNodes", "electionTimeoutMs", "fsync", "threads",
    "totalOps", "throughputOpsSec", "avgMs", "p50Ms", "p95Ms", "p99Ms", "failoverMs",
]


def load_nodes(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)["nodes"]


async def rpc(host, port, obj, timeout=5.0):
    reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
    try:
        writer.write((json.dumps(obj) + "\n").encode())
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout)
        if not line:
            return None
        return json.loads(line.decode())
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def fire(host, port, obj, timeout=2.0):
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout)
        writer.write((json.dumps(obj) + "\n").encode())
        await writer.drain()
        writer.close()
    except Exception:
        pass


async def find_leader(nodes):
    best_term = -1
    best = None
    for n in nodes:
        try:
            resp = await rpc(n["host"], n["port"], {"type": "LEADER_QUERY"}, timeout=2.0)
        except Exception:
            continue
        if resp and resp.get("role") == "LEADER" and resp.get("currentTerm", -1) > best_term:
            best_term = resp["currentTerm"]
            best = n
    return best


async def worker(host, port, state, read_ratio, latencies):
    reader, writer = await asyncio.open_connection(host, port)
    try:
        while True:
            idx = state["next"]
            if idx >= state["total"]:
                break
            state["next"] = idx + 1
            if random.random() < read_ratio:
                obj = {"type": "CLIENT_GET", "requestId": "g%d" % idx, "key": "k%d" % (idx % 256)}
            else:
                obj = {"type": "CLIENT_PUT", "requestId": "p%d" % idx, "key": "k%d" % (idx % 256), "value": str(idx)}
            t0 = time.perf_counter()
            writer.write((json.dumps(obj) + "\n").encode())
            await writer.drain()
            line = await asyncio.wait_for(reader.readline(), 15.0)
            dt = time.perf_counter() - t0
            if not line:
                break
            resp = json.loads(line.decode())
            if resp.get("status") == "OK":
                latencies.append(dt)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


def pct(sorted_ms, p):
    if not sorted_ms:
        return 0.0
    k = int(p * len(sorted_ms) / 100)
    if k >= len(sorted_ms):
        k = len(sorted_ms) - 1
    return sorted_ms[k]


async def run_load(nodes, threads, total, read_ratio):
    leader = await find_leader(nodes)
    if leader is None:
        raise RuntimeError("no leader")
    warm = min(500, max(100, total // 20))
    wstate = {"next": 0, "total": warm}
    wtasks = [asyncio.create_task(worker(leader["host"], leader["port"], wstate, read_ratio, []))
              for _ in range(min(threads, 16))]
    await asyncio.gather(*wtasks, return_exceptions=True)
    leader = await find_leader(nodes) or leader
    latencies = []
    state = {"next": 0, "total": total}
    start = time.perf_counter()
    tasks = [asyncio.create_task(worker(leader["host"], leader["port"], state, read_ratio, latencies))
             for _ in range(threads)]
    await asyncio.gather(*tasks, return_exceptions=True)
    elapsed = time.perf_counter() - start
    ms = sorted(d * 1000.0 for d in latencies)
    ops = len(ms)
    return {
        "ops": ops,
        "throughput": ops / elapsed if elapsed > 0 else 0.0,
        "avg": sum(ms) / ops if ops else 0.0,
        "p50": pct(ms, 50),
        "p95": pct(ms, 95),
        "p99": pct(ms, 99),
    }


async def run_failover(nodes):
    leader = await find_leader(nodes)
    if leader is None:
        raise RuntimeError("no leader")
    rest = [n for n in nodes if n["id"] != leader["id"]]
    await fire(leader["host"], leader["port"], {"type": "KILL"})
    start = time.perf_counter()
    deadline = start + 30.0
    while time.perf_counter() < deadline:
        new = await find_leader(rest)
        if new is not None:
            try:
                resp = await rpc(new["host"], new["port"],
                                 {"type": "CLIENT_PUT", "requestId": "failover", "key": "failover", "value": "1"},
                                 timeout=2.0)
            except Exception:
                resp = None
            if resp and resp.get("status") == "OK":
                return (time.perf_counter() - start) * 1000.0
        await asyncio.sleep(0.02)
    return -1.0


def append_row(path, row):
    exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not exists:
            w.writerow(HEADER)
        w.writerow([row.get(k, "") for k in HEADER])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--peers", default="peers.json")
    ap.add_argument("--mode", choices=["load", "failover"], default="load")
    ap.add_argument("--part", default="A")
    ap.add_argument("--scenario", default="")
    ap.add_argument("--live-nodes", type=int, default=5)
    ap.add_argument("--election-timeout", default="150-300")
    ap.add_argument("--fsync", default="on")
    ap.add_argument("--threads", type=int, default=100)
    ap.add_argument("--total-ops", type=int, default=10000)
    ap.add_argument("--read-ratio", type=float, default=0.0)
    ap.add_argument("--out", default="benchmarks/results.csv")
    args = ap.parse_args()

    nodes = load_nodes(args.peers)
    row = {
        "part": args.part,
        "scenario": args.scenario,
        "liveNodes": args.live_nodes,
        "electionTimeoutMs": args.election_timeout,
        "fsync": args.fsync,
        "threads": args.threads,
        "totalOps": args.total_ops,
    }

    if args.mode == "load":
        res = asyncio.run(run_load(nodes, args.threads, args.total_ops, args.read_ratio))
        row["totalOps"] = res["ops"]
        row["throughputOpsSec"] = round(res["throughput"], 1)
        row["avgMs"] = round(res["avg"], 3)
        row["p50Ms"] = round(res["p50"], 3)
        row["p95Ms"] = round(res["p95"], 3)
        row["p99Ms"] = round(res["p99"], 3)
        print("load part=%s scenario=%s ops=%d thr=%.1f p50=%.2f p95=%.2f p99=%.2f" % (
            args.part, args.scenario, res["ops"], res["throughput"], res["p50"], res["p95"], res["p99"]))
    else:
        fo = asyncio.run(run_failover(nodes))
        row["failoverMs"] = round(fo, 1)
        row["threads"] = ""
        row["totalOps"] = ""
        print("failover part=%s scenario=%s failoverMs=%.1f" % (args.part, args.scenario, fo))

    append_row(args.out, row)


if __name__ == "__main__":
    main()
