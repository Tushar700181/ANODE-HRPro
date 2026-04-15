import subprocess, time, sys, os

# --- RA-STREAM CONFIGURATION (Adapted for VM Environment) ---
# We use sensitive thresholds to detect CPU spikes on 1-core VMs
T_UNDER = 0.35  # Threshold for underload [cite: 468, 587]
T_OVER = 0.45   # Threshold for overload [cite: 468, 587]

WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3"]
SABOTAGE_NODE = "hadoop-worker3"
JAR_PATH = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
INPUT_FILE = "/user/hadoop/single_big_input.txt"

# --- PART 1 PROGRESS: Historical ANODE Baseline ---
# Replace these with your actual best weights from WordCount
ANODE_BASELINE = {
    "hadoop-worker1": 0.8, 
    "hadoop-worker2": 1.2, 
    "hadoop-worker3": 1.5
}

def run_cmd(cmd):
    return subprocess.run(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def get_live_r(worker):
    """Ra-Stream Data Monitor: Real-time collection of resource utilization [cite: 352, 552]"""
    cmd = f"ssh {worker} 'python3 ~/worker_health.py'"
    try:
        # Returns weighted R = alpha*CPU + beta*MEM + gamma*IO [cite: 215]
        return float(subprocess.check_output(cmd, shell=True).decode().strip())
    except: return 0.5

def reset_to_anode_baseline(workload):
    """Maintain Part 1 progress by resetting to historical optimized weights"""
    xml_path = os.path.expanduser(f"~/{workload}.xml")
    with open(xml_path, "w") as f:
        f.write(",".join([f"{k}:{v}" for k, v in ANODE_BASELINE.items()]))
    subprocess.run(f"python3 ~/anode_agent.py {workload}", shell=True, stdout=subprocess.DEVNULL)

def apply_adaptive_sync(workload):
    """Ra-Stream Resource Scaling: Dynamic adjustment based on thresholds [cite: 351, 465, 495]"""
    print(f"\n[4/7] ADAPTIVE SYNC: Sensing changes in node health...")
    new_weights = {}
    
    for worker in WORKERS:
        ci_hist = ANODE_BASELINE.get(worker, 1.0)
        r_live = get_live_r(worker)
        
        # Scaling logic: Prevent performance degradation from overload [cite: 237, 290, 680]
        if r_live > T_OVER:
            status = "!! OVERLOADED !!"
            adjustment = 0.5  # Fine-grained penalty (Resource Shrink) [cite: 288, 306, 500]
        elif r_live < T_UNDER:
            status = "   UNDERLOADED  "
            adjustment = 1.2  # Surplus utilization (Resource Extend) [cite: 288, 290, 306, 499]
        else:
            status = "     STABLE     "
            adjustment = 1.0
            
        final_ci = round(ci_hist * adjustment, 4)
        new_weights[worker] = final_ci
        print(f"    -> {worker:15} | R: {r_live:.2f} | {status} | Ci: {ci_hist} -> {final_ci}")

    xml_path = os.path.expanduser(f"~/{workload}.xml")
    with open(xml_path, "w") as f:
        f.write(",".join([f"{k}:{v}" for k, v in new_weights.items()]))
    subprocess.run(f"python3 ~/anode_agent.py {workload}", shell=True, stdout=subprocess.DEVNULL)

def start_sabotage():
    print(f"\n[!] SABOTAGE: Initiating fluctuating workload on {SABOTAGE_NODE}[cite: 16, 39]...")
    # Non-blocking sabotage to ensure stress is ACTIVE during the job run
    cmd = f"ssh {SABOTAGE_NODE} 'nohup timeout 120s yes > /dev/null & yes > /dev/null &'"
    subprocess.Popen(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(10) # Let the fluctuation stabilize [cite: 675, 676]

def run_job(label):
    output = f"/user/hadoop/output_adaptive_{label}_{int(time.time())}"
    start = time.time()
    subprocess.run(f"hadoop jar {JAR_PATH} wordcount {INPUT_FILE} {output}", 
                   shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return round(time.time() - start, 2)

# --- MAIN EXPERIMENT ---
print("\n" + "="*65 + "\n PART 2: ANODE-ADAPTIVE (Ra-Stream Real-Time Scaling) \n" + "="*65)

# STAGE 1: Static ANODE under stress
reset_to_anode_baseline("wordcount")
start_sabotage()
print("[STAGE 1] Running Static ANODE (Historical awareness only)...")
t_static = run_job("static_stress")
subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes'", shell=True, stdout=subprocess.DEVNULL)
print(f"    -> Execution Time: {t_static}s")

time.sleep(15) # Cluster cooldown

# STAGE 2: Adaptive ANODE under stress
reset_to_anode_baseline("wordcount")
start_sabotage()
apply_adaptive_sync("wordcount")
print("[STAGE 2] Running ANODE-Adaptive (Fine-grained live scaling)...")
t_adaptive = run_job("adaptive_stress")
subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes'", shell=True, stdout=subprocess.DEVNULL)
print(f"    -> Execution Time: {t_adaptive}s")

# FINAL ANALYSIS
improvement = ((t_static - t_adaptive) / t_static) * 100
print("\n" + "="*65 + f"\n RESULTS: ADAPTIVE RECOVERY | Improvement: {improvement:.2f}% \n" + "="*65)
