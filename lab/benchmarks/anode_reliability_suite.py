import subprocess, time, sys, os, re

# --- RA-STREAM RESOURCE PARAMETERS ---
ALPHA, BETA = 0.50, 0.35
WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3"]
SABOTAGE_NODE = "hadoop-worker3"
JAR_PATH = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
INPUT_FILE = "/user/hadoop/stress_test_input.txt"
ANODE_BASELINE = {"hadoop-worker1": 0.8, "hadoop-worker2": 1.0, "hadoop-worker3": 1.2}

def get_live_r(worker, wtype="default"):
    cmd = f"ssh {worker} 'python3 ~/worker_health.py --type {wtype}'"
    try: return float(subprocess.check_output(cmd, shell=True).decode().strip())
    except: return 0.5

def run_tracked_job(label):
    output = f"/user/hadoop/output_rel_{label}_{int(time.time())}"
    cmd = f"hadoop jar {JAR_PATH} wordcount {INPUT_FILE} {output}"
    
    print(f"[*] Starting {label} Job...")
    process = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)
    
    start_time = time.time()
    while True:
        line = process.stdout.readline()
        if not line and process.poll() is not None: break
        
        # IMPROVED CHECK: Only parse if 'map' followed by a space and a digit exists
        # This filters out 'mapreduce' or 'mapping' noise
        if "map " in line and "reduce " in line and "%" in line:
            try:
                # Extracts the 'map X% reduce Y%' part specifically
                parts = line.split("map ")
                if len(parts) > 1:
                    progress = parts[1].strip()
                    print(f"    [STATUS] {time.strftime('%H:%M:%S')} | Map/Reduce: {progress}", end='\r')
            except IndexError:
                continue # Skip noisy lines that don't match the format

    process.wait()
    duration = round(time.time() - start_time, 2)
    print(f"\n[*] {label} Finished in {duration}s")
    return duration
"""
def apply_reliability_sync(workload):
    print(f"\n[*] RELIABILITY SYNC: Scaling resources based on live load...")
    new_weights = {}
    for worker in WORKERS:
        c_hist = ANODE_BASELINE.get(worker, 1.0)
        r_live = get_live_r(worker)
        final_ci = round(c_hist * (1.0 - r_live), 4)
        new_weights[worker] = final_ci
        print(f"    -> {worker:15} | R: {r_live:.2f} | Ci: {c_hist} -> {final_ci}")

    xml_path = os.path.expanduser(f"~/{workload}.xml")
    with open(xml_path, "w") as f:
        f.write(",".join([f"{k}:{v}" for k, v in new_weights.items()]))
    subprocess.run(f"python3 ~/anode_agent.py {workload}", shell=True, stdout=subprocess.DEVNULL)
"""

def apply_reliability_sync(workload):
    """Ra-Stream 2.0: Relative Resource Re-balancing with Workload Awareness"""
    print(f"\n[*] RELIABILITY SYNC: Calculating Relative Cluster Health...")
    
    # Classify Workload Profile
    wtype = "default"
    w_lower = workload.lower()
    if any(x in w_lower for x in ["wordcount", "k-means", "bayes"]):
        wtype = "cpu"
    elif any(x in w_lower for x in ["terasort", "sort", "random-writer"]):
        wtype = "io"
    print(f"    -> Profile: SPECIALIST ({wtype.upper()})")

    # 1. Collect all R values first (The 'Data Monitor' Phase)
    stats = []
    for worker in WORKERS:
        r = get_live_r(worker, wtype)
        stats.append((worker, r))
    
    # 2. Calculate the Cluster Average (The 'Threshold' Baseline)
    r_avg = sum([s[1] for s in stats]) / len(stats)
    print(f"    -> Cluster Average Load (R_avg): {r_avg:.4f}")

    new_weights = {}
    for worker, r_live in stats:
        c_hist = ANODE_BASELINE.get(worker, 1.0)
        
        # 3. Apply the Relative Ratio (The 'Resource Scaling' Phase)
        # We use a max/min guard to prevent weights from becoming 0 or infinity
        ratio = r_avg / max(r_live, 0.01) 
        final_ci = round(c_hist * ratio, 4)
        
        # Cap the boost at 2.5x to keep Hadoop stable
        final_ci = min(final_ci, 2.5)
        
        new_weights[worker] = final_ci
        status = "BOOSTED" if ratio > 1.0 else "PENALIZED"
        print(f"    -> {worker:15} | R: {r_live:.2f} | {status} ({ratio:.2f}x) | Ci: {final_ci}")

    # 4. Sync to Hadoop
    xml_path = os.path.expanduser(f"~/{workload}.xml")
    with open(xml_path, "w") as f:
        f.write(",".join([f"{k}:{v}" for k, v in new_weights.items()]))
    subprocess.run(f"python3 ~/anode_agent.py {workload}", shell=True, stdout=subprocess.DEVNULL)

def start_sabotage():
    print(f"\n[!] FLUCTUATION: Inducing MULTI-CORE Spike on {SABOTAGE_NODE}...")
    # This runs 4 'yes' processes, saturating the VM completely
    cmd = f"ssh {SABOTAGE_NODE} 'nohup timeout 120s bash -c \"yes > /dev/null & yes > /dev/null & yes > /dev/null & yes > /dev/null &\" &'"
    subprocess.Popen(cmd, shell=True)
    time.sleep(10)


"""
def start_sabotage():
    print(f"\n[!] FLUCTUATION: Spiking {SABOTAGE_NODE}...")
    subprocess.Popen(f"ssh {SABOTAGE_NODE} 'nohup timeout 120s yes > /dev/null &'", shell=True)
    time.sleep(5)
"""
def manage_janitor(start=True):
    if start:
        print("[*] STARTING: ANODE Zombie Janitor Daemon...")
        subprocess.Popen("nohup python3 /home/hadoop/anode_janitor.py > /dev/null 2>&1 &", shell=True)
    else:
        print("[*] STOPPING: ANODE Zombie Janitor Daemon...")
        subprocess.run("pkill -f anode_janitor.py", shell=True)

# --- MAIN EXPERIMENT ---
manage_janitor(start=True)
#print("\n" + "="*65 + "\n PART 2: ANODE-RELIABILITY ...")

# --- EXPERIMENT ---
print("\n" + "="*65 + "\n PART 2: ANODE-RELIABILITY (With Progress Tracking) \n" + "="*65)

# STAGE 1: Static
start_sabotage()
t_static = run_tracked_job("STATIC_BASELINE")
subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes'", shell=True, stdout=subprocess.DEVNULL)

print("\n--- Cooling Down (10s) ---")
time.sleep(10)

# STAGE 2: Reliability
start_sabotage()
apply_reliability_sync("wordcount")
t_rel = run_tracked_job("RELIABILITY_ADAPTIVE")
subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes'", shell=True, stdout=subprocess.DEVNULL)

# RESULTS
imp = ((t_static - t_rel) / t_static) * 100
print("\n" + "="*65 + f"\n FINAL RESULTS | Adaptive Recovery: {imp:.2f}% \n" + "="*65)

manage_janitor(start=False)
