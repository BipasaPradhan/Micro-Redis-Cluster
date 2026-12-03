#!/usr/bin/env python3
# Turn the experiment CSVs in results/ into PNG plots in results/.

import csv
import os
import sys
from collections import defaultdict

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    sys.exit("matplotlib is needed: pip3 install matplotlib")

RESULTS = os.path.join(os.path.dirname(__file__), "..", "results")

# Fixed categorical order (never cycled), plus neutral inks for references/text
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, INK_2, GRID, REFERENCE = "#1a1a1a", "#666666", "#e7e7e7", "#8a8a8a"

plt.rcParams.update(
    {
        "figure.dpi": 150,
        "font.size": 10,
        "axes.edgecolor": INK_2,
        "axes.labelcolor": INK_2,
        "axes.titlecolor": INK,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "grid.color": GRID,
        "grid.linewidth": 0.8,
        "xtick.color": INK_2,
        "ytick.color": INK_2,
        "legend.frameon": False,
        "legend.labelcolor": INK,
        "lines.linewidth": 2,
    }
)


def read(name):
    path = os.path.join(RESULTS, name)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def save(fig, name):
    fig.tight_layout()
    path = os.path.join(RESULTS, name)
    fig.savefig(path, facecolor="white")
    plt.close(fig)
    print("wrote", os.path.relpath(path))


def label_end(ax, x, y, text, color):
    """Direct label at the end of a line, in text ink with a colored marker"""
    ax.annotate(
        text, (x, y), xytext=(6, 0), textcoords="offset points",
        va="center", color=INK, fontsize=9,
    )


def balance():
    rows = read("balance.csv")
    if not rows:
        return
    by_vnodes = defaultdict(list)
    for r in rows:
        by_vnodes[int(r["vnodes"])].append(float(r["max_over_mean"]))
    vnodes = sorted(by_vnodes)
    avg = [sum(by_vnodes[v]) / len(by_vnodes[v]) for v in vnodes]
    worst = [max(by_vnodes[v]) for v in vnodes]

    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.axhline(1.0, color=REFERENCE, linestyle="--", linewidth=1.2)
    ax.text(vnodes[0], 1.0, " perfectly even", va="bottom", color=INK_2, fontsize=9)
    ax.plot(vnodes, worst, color=ORANGE, marker="o", markersize=6, label="worst ring")
    ax.plot(vnodes, avg, color=BLUE, marker="o", markersize=6, label="average ring")
    ax.set_xscale("log")
    ax.set_xticks(vnodes, [str(v) for v in vnodes])
    ax.set_xlabel("virtual nodes per storage node")
    ax.set_ylabel("fullest node ÷ average")
    ax.set_title("Balance improves with more virtual nodes", pad=10)
    ax.legend(loc="upper right")
    ax.set_ylim(0.9, max(worst) * 1.08)
    save(fig, "balance.png")


def movement():
    rows = read("movement.csv")
    if not rows:
        return
    adds = [r for r in rows if r["change"] == "add"]
    x = [f'{r["nodes_before"]}→{r["nodes_after"]}' for r in adds]
    ring = [100 * float(r["ring"]) for r in adds]
    mod_n = [100 * float(r["mod_n"]) for r in adds]
    ideal = [100 * float(r["ideal"]) for r in adds]

    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.plot(x, mod_n, color=ORANGE, marker="o", markersize=6)
    ax.plot(x, ring, color=BLUE, marker="o", markersize=6)
    ax.plot(x, ideal, color=REFERENCE, linestyle="--", linewidth=1.2)
    label_end(ax, len(x) - 1, mod_n[-1], "hash mod N", ORANGE)
    label_end(ax, len(x) - 1, ring[-1] + 3, "ring (100 vnodes)", BLUE)
    label_end(ax, len(x) - 1, ideal[-1] - 3, "ideal 1/(N+1)", REFERENCE)
    ax.set_xlabel("add-node: storage nodes before → after")
    ax.set_ylabel("keys that move (%)")
    ax.set_ylim(0, 100)
    ax.set_xlim(-0.3, len(x) + 1.6)
    ax.set_title("Adding a node: the ring moves only the new node's share", pad=10)
    save(fig, "movement.png")


def latency():
    rows = read("latency-samples.csv")
    window = read("latency-window.csv")
    if not rows or not window:
        return
    end = float(window[0]["change_end_ms"])
    bucket = 25.0  # ms
    points = {False: ([], []), True: ([], [])}
    done = {False: defaultdict(int), True: defaultdict(int)}
    for r in rows:
        if r["ok"] != "1":
            continue
        moving = r["moving"] == "1"
        start, lat = float(r["start_ms"]), float(r["latency_ms"])
        xs, ys = points[moving]
        xs.append(start)
        ys.append(max(lat, 0.01))
        done[moving][int((start + lat) // bucket)] += 1

    fig, (top, bottom) = plt.subplots(
        2, 1, figsize=(7, 5.6), sharex=True, gridspec_kw={"height_ratios": [1, 1.4]}
    )
    for ax in (top, bottom):
        ax.axvspan(0, end, color=GRID, alpha=0.9, linewidth=0)

    # Top: throughput per group (requests completed per bucket)
    lo = min(min(d) for d in done.values() if d)
    hi = max(max(d) for d in done.values() if d)
    for moving, color, name in ((False, BLUE, "non-moving keys"), (True, ORANGE, "moving keys")):
        xs = [b * bucket for b in range(lo, hi + 1)]
        ys = [done[moving].get(b, 0) * (1000 / bucket) / 1000 for b in range(lo, hi + 1)]
        top.plot(xs, ys, color=color, linewidth=1.5, label=name)
    top.set_ylabel("completed\n(thousand req/s)")
    top.set_ylim(bottom=0)
    top.set_title("Around an add-node: only moving keys wait", pad=10)
    top.legend(loc="lower left", ncols=2)
    top.text(end / 2, 0.97, "add-node in progress", transform=top.get_xaxis_transform(),
             ha="center", va="top", color=INK_2, fontsize=9)

    # Bottom: every request's latency, at the time it was sent
    bottom.scatter(*points[False], s=3, color=BLUE, alpha=0.35, linewidths=0)
    bottom.scatter(*points[True], s=3, color=ORANGE, alpha=0.6, linewidths=0)
    bottom.set_yscale("log")
    bottom.set_ylabel("latency (ms, log)")
    bottom.set_xlabel("time since add-node started (ms)")
    save(fig, "latency.png")


def router_overhead():
    rows = read("router-overhead.csv")
    if not rows:
        return
    # average SET and GET per (target, clients)
    rps = defaultdict(list)
    for r in rows:
        rps[(r["target"], r["clients"])].append(float(r["requests_per_sec"]))
    clients = sorted({c for _, c in rps}, key=int)
    direct = [sum(rps[("direct", c)]) / len(rps[("direct", c)]) / 1000 for c in clients]
    router = [sum(rps[("router", c)]) / len(rps[("router", c)]) / 1000 for c in clients]

    fig, ax = plt.subplots(figsize=(6, 3.6))
    width = 0.36
    xs = range(len(clients))
    bars_d = ax.bar([x - width / 2 - 0.01 for x in xs], direct, width, color=BLUE, label="straight to one node")
    bars_r = ax.bar([x + width / 2 + 0.01 for x in xs], router, width, color=AQUA, label="through a router")
    for bars, values in ((bars_d, direct), (bars_r, router)):
        for b, v in zip(bars, values):
            ax.annotate(f"{v:.0f}k", (b.get_x() + b.get_width() / 2, v), xytext=(0, 3),
                        textcoords="offset points", ha="center", color=INK, fontsize=9)
    for x, d, r in zip(xs, direct, router):
        ax.annotate(f"router: {100 * r / d:.0f}% of direct", (x, max(d, r)), xytext=(0, 20),
                    textcoords="offset points", ha="center", color=INK_2, fontsize=9)
    ax.set_xticks(list(xs), [f"{c} client{'s' if c != '1' else ''}" for c in clients])
    ax.set_ylabel("requests per second (thousands)")
    ax.set_ylim(0, max(direct + router) * 1.35)
    ax.grid(axis="x", visible=False)
    ax.set_title("Router overhead (redis-benchmark, SET and GET)", pad=10)
    ax.legend(loc="upper left")
    save(fig, "router-overhead.png")


if __name__ == "__main__":
    os.makedirs(RESULTS, exist_ok=True)
    balance()
    movement()
    latency()
    router_overhead()