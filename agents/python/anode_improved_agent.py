#!/usr/bin/env python3
import sys
import subprocess
import os
import argparse
import re

# --- ANODE HR-PRO (PROPOSED IMPROVEMENT) ---
# Goal: Proactive straggler mitigation using live telemetry and active resource throttling.
# Health blend is chosen explicitly per benchmark class (cpu / io / default), not inferred from job identifiers.

THRESHOLD = 0.30  # 30% stress triggers avoidance — reliable for 4-process CPU saturation (R≈0.65 when stressed)

def get_node_health(node, workload_type="default"):
    """Retrieves R-value from the worker's health script"""
    try:
        cmd = f"ssh -o ConnectTimeout=5 -o StrictHostKeyChecking=no {node} 'python3 /home/hadoop/worker_health.py --type {workload_type}'"
        output = subprocess.check_output(cmd, shell=True).decode().strip()
        return float(output)
    except:
        return 1.0 # Assume failed nodes are at max stress (100%)

def calculate_hrpro_weights(workload_type, label="wordcount"):
    nodes = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3", "hadoop-worker4"]
    weights = {}
    
    # Extract Base ANODE (NDT) weights from the correct per-workload XML.
    # wordcount.xml is no longer an alias — each workload has its own file.
    base_weights = {}
    xml_path = os.path.expanduser(f"~/{label}.xml")
    try:
        with open(xml_path, "r") as f:
            lines = f.read().splitlines()
            if lines:
                for pair in lines[0].split(","):
                    if ":" in pair:
                        node_name, w_val = pair.split(":")
                        base_weights[node_name] = float(w_val)
        print(f"[*] ANODE HR-PRO: Loaded base NDT weights from ~/{label}.xml")
    except Exception as e:
        print(f"[WARN] Could not parse base NDT weights from ~/{label}.xml. Defaulting baseline to 1.0.")

    print(f"[*] ANODE HR-PRO: Calculating Live Health weights for profile: {workload_type.upper()}...")
    for node in nodes:
        r = get_node_health(node, workload_type)
        
        # Mathematical blend: Start with NDT history, penalize if live saturation occurs
        baseline = base_weights.get(node, 1.0)
        
        # Binary Thresholding for Force Avoidance
        if r > THRESHOLD:
            weight = 0.00  # Completely avoid this node dynamically
            status = " CRITICAL (Saturated)"
        else:
            weight = baseline # Keep its historical NDT limitation!
            status = " HEALTHY (Stable) -> Keeping NDT Base: [Optimised]"
            
        weights[node] = weight
        print(f"    - {node}: {status}")

    # Safeguard: If ALL nodes are above threshold, don't zero everyone.
    # Instead, zero out only the most stressed node(s).
    if all(w == 0.0 for w in weights.values()):
        print("[!] ANODE HR-PRO: All nodes above threshold. Safety override: only avoiding worst node.")
        node_rs = {n: get_node_health(n, workload_type) for n in nodes}
        max_r = max(node_rs.values())
        for n in nodes:
            if node_rs[n] < max_r - 0.01: # Small epsilon
                weights[n] = 1.0
            
    return weights

def apply_hrpro_strategy(weights, label):
    """Saves weights and triggers the full HDFS/YARN sync"""
    weights_str = ",".join([f"{k}:{v}" for k, v in weights.items()])
    
    import math
    if label == "wordcount": ds = 150 * 1024 * 1024
    elif label == "sort": ds = 150 * 1024 * 1024
    elif label == "terasort": ds = 100 * 1024 * 1024
    elif label == "kmeans": ds = 18 * 1024 * 1024
    else: ds = 100 * 1024 * 1024
    
    btotal = max(1, math.ceil(ds / (64 * 1024 * 1024)))
    
    # Write the specific label version (e.g. terasort.xml) for audit
    label_xml = os.path.expanduser(f"~/{label}.xml")
    with open(label_xml, "w") as f:
        f.write(f"{weights_str}\n{btotal}\n")
    
    print(f"[*] ANODE HR-PRO: Syncing configuration to HDFS/YARN Enforcer (Btotal={btotal})...")
    # This calls anode_agent.py which handles both HDFS weights and YARN throttling (vCores=0)
    subprocess.run(f"python3 /home/hadoop/anode_agent.py {label}", shell=True)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ANODE HR-Pro Agent: Proactive Health Enforcer")
    parser.add_argument("--health-profile", choices=["cpu", "io", "default"], default="default",
                        help="The health blend to use (based on alpha, beta, gamma in worker_health.py)")
    parser.add_argument("label", nargs="?", default="wordcount",
                        help="Optional label for the sidecar config file (default: wordcount)")
    
    args = parser.parse_args()
    
    weights = calculate_hrpro_weights(args.health_profile, args.label)
    apply_hrpro_strategy(weights, args.label)
    
    print(f"[✔] ANODE HR-PRO: Strategy '{args.health_profile}' applied for '{args.label}'.")
