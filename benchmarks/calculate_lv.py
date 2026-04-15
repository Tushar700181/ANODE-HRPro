#!/usr/bin/env python3
"""
calculate_lv.py — Load Variance (LV) per Verma et al. 2025 Equation 6
======================================================================

Paper Equation 6:
  LV = (1/N) * Σ_i (BAi/Ci  -  mean(BA/C))^2

Where:
  BAi = ACTUAL block count on node i (from hdfs dfsadmin -report)
  Ci  = Processing capacity for node i (from ~/wordcount.xml)
  N   = number of nodes

The previous implementation computed std-dev of raw block counts, which is
dimensionally wrong and ignores node capacity.

Usage:
  python3 calculate_lv.py                  # reads Ci from ~/wordcount.xml
  python3 calculate_lv.py --vanilla        # compare mode: also show LV for a
                                            # vanilla (equal-weight) scenario
"""

import subprocess
import re
import math
import os
import sys
import argparse

WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3", "hadoop-worker4"]


def get_actual_block_counts():
    """
    Read actual block counts per node from `hdfs dfsadmin -report`.
    Returns dict { hostname -> block_count }
    """
    try:
        report = subprocess.check_output(
            ["hdfs", "dfsadmin", "-report"], stderr=subprocess.DEVNULL
        ).decode("utf-8")
    except Exception as e:
        print(f"  [ERROR] hdfs dfsadmin -report failed: {e}")
        return {}

    hostnames = re.findall(r"Hostname:\s+(\S+)", report)
    blocks    = re.findall(r"Num of Blocks:\s+(\d+)", report)

    if not hostnames or len(hostnames) != len(blocks):
        print("  [WARN] Could not parse dfsadmin report cleanly.")
        return {}

    data = {}
    for h, b in zip(hostnames, blocks):
        # Normalise hostname to short form (strip domain if present)
        short = h.split(".")[0]
        data[short] = int(b)

    return data


def get_capacities_from_xml():
    """
    Read normalised weights from ~/wordcount.xml (line 1).
    These are proportional to Ci (max node = 1.0).
    Returns dict { hostname -> weight }
    """
    xml_path = os.path.expanduser("~/wordcount.xml")
    if not os.path.exists(xml_path):
        print("  [WARN] ~/wordcount.xml not found. Assuming equal capacities.")
        return {w: 1.0 for w in WORKERS}

    try:
        with open(xml_path) as f:
            line1 = f.readline().strip()
        caps = {}
        for pair in line1.split(","):
            parts = pair.strip().split(":")
            if len(parts) == 2:
                host   = parts[0].strip()
                weight = float(parts[1].strip())
                short  = host.split(".")[0]
                caps[short] = weight
        return caps
    except Exception as e:
        print(f"  [ERROR] Could not parse wordcount.xml: {e}")
        return {w: 1.0 for w in WORKERS}


def calculate_lv(block_counts, capacities, label="ANODE"):
    """
    Compute Load Variance per paper Eq. 6.

    LV = (1/N) * Σ (BAi/Ci - mean(BA/C))^2

    Where BAi = actual block count, Ci = capacity weight.
    """
    nodes = sorted(set(block_counts.keys()) & set(capacities.keys()))
    if len(nodes) < 2:
        print(f"  [WARN] Not enough nodes to compute LV (found {len(nodes)}).")
        return None

    N = len(nodes)

    # Ratios ri = BAi / Ci
    ratios = {}
    for node in nodes:
        bai = block_counts.get(node, 0)
        ci  = capacities.get(node, 1.0)
        ratios[node] = bai / ci if ci > 0 else 0.0

    mean_r = sum(ratios.values()) / N

    # Eq. 6 variance
    lv = sum((r - mean_r) ** 2 for r in ratios.values()) / N

    # ── Print ────────────────────────────────────────────────────────────────
    print("\n" + "=" * 55)
    print(f"  LOAD VARIANCE AUDIT — {label}  (Verma et al. 2025 Eq.6)")
    print("=" * 55)
    print(f"  {'NODE':<22} {'Blocks(BAi)':>11} {'Capacity(Ci)':>13} {'BAi/Ci':>8}")
    print("  " + "-" * 58)
    for node in nodes:
        bai = block_counts.get(node, 0)
        ci  = capacities.get(node, 1.0)
        r   = ratios[node]
        print(f"  {node:<22} {bai:>11}   {ci:>12.4f} {r:>8.4f}")

    print("  " + "-" * 58)
    print(f"  mean(BA/C)   : {mean_r:.4f}")
    print(f"  LV (Eq.6)    : {lv:.6f}   ← lower = more balanced")

    # For reference, also print the naive block-count std dev (old metric)
    counts   = [block_counts.get(n, 0) for n in nodes]
    avg_blk  = sum(counts) / N
    naive_sd = math.sqrt(sum((x - avg_blk) ** 2 for x in counts) / N)
    print(f"  Naive StdDev : {naive_sd:.4f}   (raw block counts — NOT paper Eq.6)")
    print("=" * 55)

    return lv


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--vanilla", action="store_true",
                    help="Also show LV for equal-weight (vanilla) scenario")
    args = ap.parse_args()

    block_counts = get_actual_block_counts()
    if not block_counts:
        print("[ERROR] No block count data available. Is HDFS running?")
        sys.exit(1)

    capacities = get_capacities_from_xml()

    # ── ANODE LV (using actual Ci from wordcount.xml) ────────────────────────
    lv_anode = calculate_lv(block_counts, capacities, label="ANODE")

    if args.vanilla:
        # Vanilla = equal capacities (all 1.0) — gives you the reference LV
        equal_caps = {n: 1.0 for n in block_counts.keys()}
        lv_vanilla = calculate_lv(block_counts, equal_caps, label="VANILLA (equal Ci)")

        if lv_anode is not None and lv_vanilla is not None:
            if lv_vanilla > 0:
                improvement = (lv_vanilla - lv_anode) / lv_vanilla * 100
                print(f"\n  LV Reduction vs Vanilla: {improvement:.1f}%  "
                      f"({'✓ better balanced' if improvement > 0 else '✗ worse than vanilla'})")
