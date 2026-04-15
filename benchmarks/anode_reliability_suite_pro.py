import subprocess, time, sys, os, csv

# --- CONFIGURATION ---
WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3"]
SABOTAGE_NODE = "hadoop-worker3"
CSV_FILE = "anode_research_data.csv"
# Original ANODE Baseline weights
ANODE_HISTORICAL = {"hadoop-worker1": 0.8, "hadoop-worker2": 1.0, "hadoop-worker3": 1.2}

# --- WORKLOAD MAP ---
WORKLOADS = {
    "wordcount": {
        "jar": "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar",
        "args": "wordcount /user/hadoop/stress_test_input.txt"
    },
    "kmeans": {
        "jar": "/home/hadoop/mahout-examples.jar",
        "args": "org.apache.mahout.clustering.syntheticcontrol.kmeans.Job"
    }
}

def get_live_r(worker):
    cmd = f"ssh {worker} 'python3 ~/worker_health.py'"
    try: return float(subprocess.check_output(cmd, shell=True).decode().strip())
    except: return 0.5

def push_weights_to_cluster(workload_name, weight_dict):
    """The 'Injection' Engine: Updates the ANODE XML and notifies the Agent"""
    xml_path = os.path.expanduser(f"~/{workload_name}.xml")
    with open(xml_path, "w") as f:
        f.write(",".join([f"{k}:{v}" for k, v in weight_dict.items()]))
    subprocess.run(f"python3 ~/anode_agent.py {workload_name}", shell=True, stdout=subprocess.DEVNULL)

def apply_static_sync(workload_name):
    """Forces the cluster into the 'Original ANODE' state"""
    print(f"[*] RESET: Applying Original ANODE Static Baseline...")
    push_weights_to_cluster(workload_name, ANODE_HISTORICAL)

def apply_hybrid_sync(workload_name):
    """Calculates Ci based on Relative Cluster Health (Equation 3)"""
    print(f"\n[*] RELIABILITY SYNC: Fusing Historical Baseline with Live Telemetry...")
    stats = [(w, get_live_r(w)) for w in WORKERS]
    r_avg = sum([s[1] for s in stats]) / len(stats)
    
    new_weights = {}
    for worker, r_node in stats:
        c_hist = ANODE_HISTORICAL.get(worker, 1.0)
        ratio = r_avg / max(r_node, 0.01)
        final_ci = max(min(round(c_hist * ratio, 4), 2.5), 0.01)
        new_weights[worker] = final_ci
        print(f"    -> {worker:15} | R: {r_node:.2f} | Ci: {final_ci}")

    push_weights_to_cluster(workload_name, new_weights)

def run_job(workload_key, label):
    job = WORKLOADS[workload_key]
    out = f"/user/hadoop/out_{label}_{int(time.time())}"
    cmd = f"hadoop jar {job['jar']} {job['args']} {out}"
    print(f"[*] Executing {label}...")
    start = time.time()
    subprocess.check_call(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return round(time.time() - start, 2)

# --- UPDATED EXECUTION FLOW ---
if __name__ == "__main__":
    workload = sys.argv[1] if len(sys.argv) > 1 else "wordcount"
    
    print("\n" + "="*65 + f"\n HYBRID-REACTIVE EXPERIMENT: {workload.upper()} \n" + "="*65)

    # 1. INITIALIZE SABOTAGE (Must be active for BOTH runs)
    print(f"[*] Pre-run Cleanup & Sabotage Initialization...")
    subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes; pkill timeout'", shell=True, stderr=subprocess.DEVNULL)
    sabotage_cmd = f"ssh -f {SABOTAGE_NODE} 'nohup timeout 600s bash -c \"yes > /dev/null & yes > /dev/null & yes > /dev/null & yes > /dev/null &\" > /dev/null 2>&1 &'"
    subprocess.Popen(sabotage_cmd, shell=True)
    time.sleep(10)

    # 2. STAGE 1: STATIC ANODE (Apply original weights FIRST)
    apply_static_sync(workload) 
    t_static = run_job(workload, "STATIC_BASELINE")
    
    print(f"\n--- Resyncing Cluster ---")
    time.sleep(5)

    # 3. STAGE 2: HYBRID-REACTIVE PRO
    apply_hybrid_sync(workload) 
    t_pro = run_job(workload, "HYBRID_REACTIVE_PRO")
    
    # 4. FINAL CLEANUP
    subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes; pkill timeout'", shell=True)

    # 5. ANALYSIS
    imp = ((t_static - t_pro) / t_static) * 100
    print("\n" + "="*65 + f"\n FINAL IMPROVEMENT: {imp:.2f}% \n" + "="*65)
