import subprocess
import os
import sys

# Ra-Stream Thresholds 
T_UNDER = 0.60
T_OVER = 0.75

WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3"]

def get_live_r(worker_host, wtype="default"):
    """Fetch live R from a worker using SSH"""
    cmd = f"ssh {worker_host} 'python3 ~/worker_health.py --type {wtype}'"
    try:
        return float(subprocess.check_output(cmd, shell=True).decode().strip())
    except:
        return 0.5 # Default middle-ground if node is unreachable

def apply_adaptive_logic(workload_name):
    xml_path = os.path.expanduser(f"~/{workload_name}.xml")
    
    # 1. Read existing historical weights (from Part 1)
    with open(xml_path, "r") as f:
        data = f.read().split(',')
        weights = {item.split(':')[0]: float(item.split(':')[1]) for item in data}

    new_weights = {}
    print(f"\n--- ANODE-Adaptive Sync: {workload_name} ---")

    # Classify Workload Profile
    wtype = "default"
    w_lower = workload_name.lower()
    if any(x in w_lower for x in ["wordcount", "k-means", "bayes"]):
        wtype = "cpu"
    elif any(x in w_lower for x in ["terasort", "sort", "random-writer"]):
        wtype = "io"
    print(f"    -> Profile: SPECIALIST ({wtype.upper()})")
    
    for worker in WORKERS:
        live_r = get_live_r(worker, wtype)
        hist_ci = weights.get(worker, 1.0)
        
        # Ra-Stream Logic: Resource Scaling [cite: 472, 495]
        if live_r > T_OVER:
            # Penalize: Node is overwhelmed [cite: 40]
            status = "OVERLOADED"
            final_ci = hist_ci * 0.5 
        elif live_r < T_UNDER:
            # Boost: Node has surplus [cite: 41]
            status = "UNDERLOADED"
            final_ci = hist_ci * 1.5
        else:
            status = "STABLE"
            final_ci = hist_ci

        new_weights[worker] = round(final_ci, 4)
        print(f" {worker:15} | R: {live_r:.2f} | {status:11} | New Ci: {new_weights[worker]}")

    # 2. Save the adaptive weights
    with open(xml_path, "w") as f:
        f.write(",".join([f"{k}:{v}" for k, v in new_weights.items()]))
    
    # 3. Trigger the standard ANODE HDFS sync
    subprocess.run(f"python3 ~/anode_agent.py {workload_name}", shell=True)

if __name__ == "__main__":
    apply_adaptive_logic(sys.argv[1] if len(sys.argv) > 1 else "wordcount")
