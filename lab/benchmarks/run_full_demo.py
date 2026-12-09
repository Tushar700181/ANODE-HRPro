#!/usr/bin/env python3
"""
run_full_demo.py — ANODE Thesis Master Evaluation Suite
=======================================================
This script runs the entire evaluation pipeline for the ANODE framework:
1. TEST 1: Vanilla Hadoop vs. Base ANODE
2. TEST 2: Base ANODE vs. ANODE HR-Pro (Dynamic Stragglers)

Results are aggregated into a single Table 2-format summary matching
Verma et al. (2025).

Usage: python3 run_full_demo.py
"""

import subprocess, time, csv, os, sys
from datetime import datetime

def banner(msg):
    print(f"\n{'#'*70}\n### {msg}\n{'#'*70}")

def run_script(name, path):
    print(f"\n[▶] Starting {name}...")
    t0 = time.time()
    # We pipe to both stdout and a log file
    log_file = f"/home/hadoop/{name.lower().replace(' ', '_')}.log"
    with open(log_file, "w") as f:
        process = subprocess.Popen(["python3", path], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in process.stdout:
            print(line, end="")
            f.write(line)
    process.wait()
    elapsed = round(time.time() - t0, 2)
    if process.returncode == 0:
        print(f"\n[✔] {name} completed in {elapsed}s.")
    else:
        print(f"\n[❌] {name} failed with exit code {process.returncode}.")
    return process.returncode == 0

def run_all():
    banner("ANODE FRAMEWORK: FULL THESIS DEMO RUN")
    print(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # 1. Run Test 1
    if not run_script("Test 1 (Vanilla vs ANODE)", "/home/hadoop/demo_vanilla_vs_anode.py"):
        print("Stopping due to Test 1 failure.")
        return

    print("\n[*] Cluster cooling down (30s)...")
    time.sleep(30)

    # 2. Run Test 2
    if not run_script("Test 2 (ANODE vs HR-Pro)", "/home/hadoop/demo_anode_vs_hrpro.py"):
        print("Stopping due to Test 2 failure.")
        return

    # 3. Final Summary Table (reads from pernode results)
    banner("FINAL EVALUATION SUMMARY (Table 2 Format)")
    try:
        subprocess.run(["python3", "/home/hadoop/anode_pernode_analyzer.py", "--mode", "3way"], check=True)
    except:
        print("[ERROR] Failed to generate 3-way final analysis.")

if __name__ == "__main__":
    run_all()
