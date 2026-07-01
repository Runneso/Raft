import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results.csv")
FIG = os.path.join(HERE, "figures")
os.makedirs(FIG, exist_ok=True)


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def load():
    rows = []
    with open(RESULTS, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rows.append(r)
    return rows


def plot_part_a(rows):
    a = [r for r in rows if r["part"] == "A"]
    a.sort(key=lambda r: -int(r["liveNodes"]))
    if not a:
        return
    xs = [r["liveNodes"] for r in a]
    ys = [num(r["throughputOpsSec"]) for r in a]
    plt.figure(figsize=(6, 4))
    plt.bar(xs, ys, color="#4C78A8")
    for i, v in enumerate(ys):
        plt.text(i, v, "%.0f" % v, ha="center", va="bottom")
    plt.xlabel("live nodes")
    plt.ylabel("throughput, ops/sec")
    plt.title("Part A: throughput vs live nodes (100% put, fsync on)")
    plt.tight_layout()
    plt.savefig(os.path.join(FIG, "partA_throughput.svg"))
    plt.close()


def plot_part_b(rows):
    b = [r for r in rows if r["part"] == "B"]
    if not b:
        return
    xs = [r["electionTimeoutMs"] for r in b]
    ys = [num(r["failoverMs"]) for r in b]
    plt.figure(figsize=(6, 4))
    plt.bar(xs, ys, color="#F58518")
    for i, v in enumerate(ys):
        plt.text(i, v, "%.0f" % v, ha="center", va="bottom")
    plt.xlabel("election timeout, ms")
    plt.ylabel("failover, ms")
    plt.title("Part B: failover time vs election timeout")
    plt.tight_layout()
    plt.savefig(os.path.join(FIG, "partB_failover.svg"))
    plt.close()


def plot_part_c(rows):
    c = [r for r in rows if r["part"] == "C"]
    if not c:
        return
    by = {r["fsync"]: r for r in c}
    metrics = ["avgMs", "p50Ms", "p95Ms", "p99Ms"]
    x = np.arange(len(metrics))
    w = 0.35
    on = [num(by.get("on", {}).get(m, 0)) for m in metrics]
    off = [num(by.get("off", {}).get(m, 0)) for m in metrics]
    plt.figure(figsize=(6, 4))
    plt.bar(x - w / 2, on, w, label="fsync on", color="#4C78A8")
    plt.bar(x + w / 2, off, w, label="fsync off", color="#54A24B")
    plt.xticks(x, metrics)
    plt.ylabel("latency, ms")
    plt.title("Part C: put latency, fsync on vs off")
    plt.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(FIG, "partC_fsync_latency.svg"))
    plt.close()


def main():
    rows = load()
    plot_part_a(rows)
    plot_part_b(rows)
    plot_part_c(rows)
    print("figures written to", FIG)


if __name__ == "__main__":
    main()
