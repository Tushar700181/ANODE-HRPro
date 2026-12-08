#!/usr/bin/env python3
"""Draws the README result charts from the measured lab numbers.

Numbers are wall-clock seconds from the 5-VM Hadoop 3.4.1 cluster
(see hrpro_report_v2.pdf, Tables 2 and 4).
Usage: python scripts/make_result_charts.py   (needs matplotlib)
"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

OUT = os.path.join(os.path.dirname(__file__), "..", "docs", "images")

TEST1 = {  # Worker 1 throttled to 50 % CPU
    "WordCount": (55, 39), "Sort": (58, 47), "TeraSort": (83, 70),
    "K-Means": (70, 49), "Bayesian": (143, 119), "Sleep": (69, 67),
}
TEST2 = {  # Worker 1 throttled + Worker 3 CPU-stressed
    "WordCount": (133, 107), "Sort": (59, 51), "TeraSort": (85, 77),
    "K-Means": (33, 27), "Bayesian": (145, 139), "Sleep": (70, 71),
}
C = {"vanilla": "#257de0", "anode": "#f47230", "hrpro": "#00b894"}
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"


def chart(data, labels, colors, title, fname):
    names = list(data)
    fig, ax = plt.subplots(figsize=(9, 4.2), dpi=160)
    w = 0.36
    for i, (lab, col) in enumerate(zip(labels, colors)):
        xs = [k + (i - 0.5) * (w + 0.02) for k in range(len(names))]
        vals = [data[n][i] for n in names]
        ax.bar(xs, vals, width=w, color=col, label=lab, zorder=3)
    for k, n in enumerate(names):
        a, b = data[n]
        gain = (a - b) / a * 100
        ax.text(k, max(a, b) + 3, (f"{gain:.0f}% faster" if gain >= 0 else f"{-gain:.0f}% slower"), ha="center", va="bottom",
                fontsize=9, color=INK, fontweight="bold" if gain >= 10 else "normal")
    ax.set_xticks(range(len(names)), names, color=INK)
    ax.set_ylabel("Job time (s), lower is better", color=MUTED)
    ax.set_title(title, loc="left", color=INK, fontsize=13, pad=12)
    ax.grid(axis="y", color=GRID, zorder=0)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(MUTED)
    ax.tick_params(colors=MUTED, length=0)
    ax.set_ylim(0, max(max(v) for v in data.values()) * 1.15)
    ax.legend(frameon=False, loc="upper left", ncol=2)
    fig.tight_layout()
    fig.savefig(os.path.join(OUT, fname), facecolor="white")
    print("wrote", fname)


def avg_gain(d, skip=()):
    g = [(a - b) / a for n, (a, b) in d.items() if n not in skip]
    return sum(g) / len(g) * 100


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    chart(TEST1, ["Default Hadoop", "ANODE"], [C["vanilla"], C["anode"]],
          "Test 1: Default Hadoop vs ANODE (worker 1 throttled to 50% CPU)", "test1_vanilla_vs_anode.png")
    chart(TEST2, ["ANODE", "HR-Pro"], [C["anode"], C["hrpro"]],
          "Test 2: ANODE vs HR-Pro (worker 1 throttled + worker 3 CPU-stressed)", "test2_anode_vs_hrpro.png")
    print(f"Test 1 average gain: {avg_gain(TEST1):.1f}%  (without Sleep: {avg_gain(TEST1, ['Sleep']):.1f}%)")
    print(f"Test 2 average gain: {avg_gain(TEST2):.1f}%  (without Sleep: {avg_gain(TEST2, ['Sleep']):.1f}%)")
