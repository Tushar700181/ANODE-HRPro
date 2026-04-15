import subprocess, time, csv, os, sys

# --- ANODE THESIS MARATHON (PER-PHASE PLACEMENT MODE) ---
# Key Principle: HDFS weights only matter at WRITE TIME.
# Therefore, data must be uploaded AFTER weights are applied per phase.

HADOOP_BIN = "/usr/local/hadoop/bin/hadoop"
HDFS_BIN = "/usr/local/hadoop/bin/hdfs"
HADOOP_JAR = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
CSV_FILE = "anode_3way_results.csv"
SABOTAGE_NODE = "hadoop-worker3"
WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3", "hadoop-worker4"]

SPEC_OFF = "-Dmapreduce.map.speculative=false -Dmapreduce.reduce.speculative=false"
SPEC_ON  = "-Dmapreduce.map.speculative=true  -Dmapreduce.reduce.speculative=true"
MEM_LIMITS = "-Dmapreduce.map.memory.mb=1024 -Dmapreduce.reduce.memory.mb=1536"

WC_INPUT  = "/user/hadoop/test_input_anode.txt"
TS_INPUT  = "/user/hadoop/tera_in_anode"
WC_OUTPUT = "/user/hadoop/out_wordcount"
TS_OUTPUT = "/user/hadoop/out_terasort"
LOCAL_SRC = "/home/hadoop/single_big_input.txt"

WC_CMD = f"{HADOOP_BIN} jar {HADOOP_JAR} wordcount {{spec}} {MEM_LIMITS} {WC_INPUT} {WC_OUTPUT}"
TS_GEN = f"{HADOOP_BIN} jar {HADOOP_JAR} teragen {MEM_LIMITS} 7000000 {TS_INPUT}"
TS_CMD = f"{HADOOP_BIN} jar {HADOOP_JAR} terasort {{spec}} {MEM_LIMITS} {TS_INPUT} {TS_OUTPUT}"

def sync_disks():
    for w in WORKERS:
        subprocess.run(f"ssh -o StrictHostKeyChecking=no {w} 'sync'", shell=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)

def upload_wordcount_data():
    """Upload fresh 700MB -- called AFTER weights are set so blocks land correctly."""
    print("    [*] Uploading fresh 700MB (Placement honors current weights)...")
    subprocess.run(f"{HDFS_BIN} dfs -rm -f {WC_INPUT}", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(f"head -c 700M {LOCAL_SRC} > /tmp/thesis_wc.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -put /tmp/thesis_wc.txt {WC_INPUT}", shell=True)

def gen_terasort_data():
    """Generate fresh TeraSort data -- called AFTER weights are set."""
    print("    [*] Generating fresh 7M TeraSort records (Placement honors current weights)...")
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {TS_INPUT} 2>/dev/null", shell=True)
    subprocess.run(TS_GEN, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def generate_history():
    """Phase 0: Run a 200MB job WITHOUT sabotage so Base ANODE learns
    the true baseline NDT for each node (Worker1=slow due to 50% cap,
    Worker3=normal). This is critical: if we train WITH sabotage, ANODE
    incorrectly marks Worker3 as slow in history."""
    print("\n[PHASE 0] TRAINING: Clean run (NO sabotage) to build NDT baseline...")
    # Safety: ensure no leftover stress before training
    stop_sabotage()
    subprocess.run(f"head -c 200M {LOCAL_SRC} > /tmp/train.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -put -f /tmp/train.txt /user/hadoop/train.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -rm -r /user/hadoop/train_out 2>/dev/null",
                   shell=True, stdout=subprocess.DEVNULL)
    subprocess.run(
        f"{HADOOP_BIN} jar {HADOOP_JAR} wordcount "
        f"-Dmapreduce.job.name=anode_train {MEM_LIMITS} "
        f"/user/hadoop/train.txt /user/hadoop/train_out",
        shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(f"{HDFS_BIN} dfs -rm -r /user/hadoop/train_out 2>/dev/null",
                   shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print("[PHASE 0] Clean training complete. NDT history secured. ✔")

def start_sabotage():
    print(f"[!] INJECTING SABOTAGE on {SABOTAGE_NODE}...")
    cmd = (f"ssh -o StrictHostKeyChecking=no {SABOTAGE_NODE} "
           f"'nohup bash -c \"(for i in {{1..10}}; do yes > /dev/null & done); "
           f"while true; do sleep 1; done &\" > /dev/null 2>&1 &'")
    subprocess.run(cmd, shell=True)
    time.sleep(10)  # Let stress saturate

def stop_sabotage():
    print(f"[!] LIFTING SABOTAGE from {SABOTAGE_NODE}...")
    subprocess.run(
        f"ssh -o StrictHostKeyChecking=no {SABOTAGE_NODE} "
        f"'pkill -9 -u hadoop yes; rm -f /tmp/test_io'",
        shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(8)  # Let the node fully recover

def run_job(cmd, spec_flag):
    full_cmd = cmd.format(spec=spec_flag)
    t0 = time.time()
    res = subprocess.run(full_cmd, shell=True, capture_output=True, text=True)
    elapsed = round(time.time() - t0, 2)
    if res.returncode != 0:
        print(f"    [❌] Job failed! stderr: {res.stderr[-300:]}")
        return 999
    return elapsed

def run_wordcount():
    print("\n[▶] WORKLOAD: WORDCOUNT")
    results = {}

    # ---- VANILLA ----
    print("  Phase 1: Vanilla")
    subprocess.run(["python3", "/home/hadoop/anode_agent.py", "reset"],
                   capture_output=True)
    sync_disks()
    upload_wordcount_data()                         # <-- AFTER reset weights
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {WC_OUTPUT} 2>/dev/null", shell=True)
    start_sabotage()
    results["vanilla"] = run_job(WC_CMD, SPEC_OFF)
    stop_sabotage()
    time.sleep(15)

    # ---- BASE ANODE ----
    print("  Phase 2: Base ANODE")
    subprocess.run(["python3", "/home/hadoop/anode_base_agent.py", "wordcount"],
                   capture_output=True)
    sync_disks()
    upload_wordcount_data()                         # <-- AFTER NDT weights applied
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {WC_OUTPUT} 2>/dev/null", shell=True)
    start_sabotage()
    results["base"] = run_job(WC_CMD, SPEC_OFF)
    stop_sabotage()
    time.sleep(15)

    # ---- HR-PRO ----
    print("  Phase 3: ANODE HR-Pro")
    start_sabotage()                                # Inject BEFORE telemetry check
    subprocess.run(["python3", "/home/hadoop/anode_improved_agent.py", "--health-profile", "cpu", "wordcount"],
                   capture_output=True)             # Reads live R-value, sets weight=0.0
    sync_disks()
    upload_wordcount_data()                         # <-- AFTER hr-pro weights applied
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {WC_OUTPUT} 2>/dev/null", shell=True)
    results["hrpro"] = run_job(WC_CMD, SPEC_ON)
    stop_sabotage()
    time.sleep(15)

    print(f"  [✔] WC: Vanilla={results['vanilla']}s | Base={results['base']}s | HR-Pro={results['hrpro']}s")
    return results

def run_terasort():
    print("\n[▶] WORKLOAD: TERASORT")
    results = {}

    # ---- VANILLA ----
    print("  Phase 1: Vanilla")
    subprocess.run(["python3", "/home/hadoop/anode_agent.py", "reset"],
                   capture_output=True)
    sync_disks()
    gen_terasort_data()                             # <-- AFTER reset weights
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {TS_OUTPUT} 2>/dev/null", shell=True)
    start_sabotage()
    results["vanilla"] = run_job(TS_CMD, SPEC_OFF)
    stop_sabotage()
    time.sleep(15)

    # ---- BASE ANODE ----
    print("  Phase 2: Base ANODE")
    subprocess.run(["python3", "/home/hadoop/anode_base_agent.py", "terasort"],
                   capture_output=True)
    sync_disks()
    gen_terasort_data()                             # <-- AFTER NDT weights applied
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {TS_OUTPUT} 2>/dev/null", shell=True)
    start_sabotage()
    results["base"] = run_job(TS_CMD, SPEC_OFF)
    stop_sabotage()
    time.sleep(15)

    # ---- HR-PRO ----
    print("  Phase 3: ANODE HR-Pro")
    start_sabotage()                                # Inject BEFORE telemetry check
    subprocess.run(["python3", "/home/hadoop/anode_improved_agent.py", "--health-profile", "io", "terasort"],
                   capture_output=True)
    sync_disks()
    gen_terasort_data()                             # <-- AFTER hr-pro weights applied
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {TS_OUTPUT} 2>/dev/null", shell=True)
    results["hrpro"] = run_job(TS_CMD, SPEC_ON)
    stop_sabotage()
    time.sleep(15)

    print(f"  [✔] TS: Vanilla={results['vanilla']}s | Base={results['base']}s | HR-Pro={results['hrpro']}s")
    return results

def execute_marathon():
    with open(CSV_FILE, 'w', newline='') as f:
        csv.writer(f).writerow(["Workload", "Vanilla_s", "BaseANODE_s", "HRPro_s"])

    print("\n🏁 ANODE MARATHON: PER-PHASE PLACEMENT MODE\n" + "="*50)

    generate_history()

    wc  = run_wordcount()
    ts  = run_terasort()

    with open(CSV_FILE, 'a', newline='') as f:
        w = csv.writer(f)
        w.writerow(["wordcount", wc["vanilla"], wc["base"], wc["hrpro"]])
        w.writerow(["terasort",  ts["vanilla"], ts["base"], ts["hrpro"]])

    print(f"\n[✔] MARATHON COMPLETE — results in {CSV_FILE}")

if __name__ == "__main__":
    execute_marathon()
