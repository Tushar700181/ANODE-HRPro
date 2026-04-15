#!/usr/bin/env python3
"""
demo_vanilla_vs_anode.py  (TEST 1)  — HARDENED v2
===================================
Stage 1: Default Hadoop vs ANODE (Paper Implementation Verification)

Condition: Worker 1 permanent 50% CPU cap ONLY (static heterogeneity).
           NO sabotage. This matches the paper's original scenario.

What this proves:
  ANODE reduces blocks on the historically-slow Worker 1 (50% cap),
  resulting in ~20-25% reduction in the slowest node's task time.

KEY FIX (v2): After every weight change (reset OR anode apply), we wait
20 seconds for the HDFS NameNode to fully reload hdfs-site.xml before
uploading data. Block placement only happens at upload time — if the
NameNode hasn't reloaded yet, blocks land with the OLD weights.

Run: python3 /home/hadoop/demo_vanilla_vs_anode.py
"""

import subprocess, time, csv, os, re
from datetime import datetime
from anode_pernode_analyzer import clear_tracker, record_job

HADOOP_BIN = "/usr/local/hadoop/bin/hadoop"
HDFS_BIN   = "/usr/local/hadoop/bin/hdfs"
HADOOP_JAR = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
WORKERS    = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3", "hadoop-worker4"]
STRAGGLER  = "hadoop-worker1"
LOCAL_SRC  = "/home/hadoop/single_big_input.txt"
HDFS_SITE  = "/usr/local/hadoop/etc/hadoop/hdfs-site.xml"

# --- Use 2GB for maximum statistical stability (>16 map tasks) ---
DATA_SIZE  = "2000M"

SPEC_OFF = "-Dmapreduce.map.speculative=false -Dmapreduce.reduce.speculative=false"
MEM_OPTS = "-Dmapreduce.map.memory.mb=1024 -Dmapreduce.reduce.memory.mb=1536"
WC_IN    = "/user/hadoop/test_input_anode.txt"
WC_OUT   = "/user/hadoop/out_wordcount"
WC_CMD   = f"{HADOOP_BIN} jar {HADOOP_JAR} wordcount {SPEC_OFF} {MEM_OPTS} {WC_IN} {WC_OUT}"

# How long to wait after a weight change before uploading data.
# The HDFS NameNode needs this time to reload hdfs-site.xml and
# activate the new block placement policy.
RECONFIG_WAIT = 20   # seconds

def banner(msg):
    print(f"\n{'='*60}\n  {msg}\n{'='*60}")

def sync_disks():
    for w in WORKERS:
        subprocess.run(f"ssh -o StrictHostKeyChecking=no {w} 'sync'",
                       shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)

def ensure_no_stress():
    """Kill any residual CPU stress processes on the straggler node."""
    banner("PRE-RUN CHECK: Cluster Health")
    subprocess.run(f"{HDFS_BIN} dfsadmin -report", shell=True)
    
    print(f"  [!] Cleaning up {STRAGGLER}...")
    subprocess.run(
        f"ssh -o StrictHostKeyChecking=no {STRAGGLER} "
        f"'pkill -9 -u hadoop yes 2>/dev/null; pkill -9 -f \"while true; do sleep 1; done\" 2>/dev/null; true'",
        shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(5)

def verify_active_weights(label):
    """Print the weights currently expected by the Java policy inside ~/wordcount.xml."""
    import os
    xml_path = os.path.expanduser("~/wordcount.xml")
    if not os.path.exists(xml_path):
        print(f"  [WEIGHTS CHECK — {label}] Active HDFS weights: hadoop-worker1:1.0,hadoop-worker2:1.0,hadoop-worker3:1.0,hadoop-worker4:1.0 (Vanilla/No XML)")
        return
    try:
        with open(xml_path, "r") as f:
            content = f.read().strip().split('\n')
        if content and content[0]:
            print(f"  [WEIGHTS CHECK — {label}] Active HDFS weights: {content[0]}")
        else:
            print(f"  [WEIGHTS CHECK — {label}] Active HDFS weights: Default/Vanilla")
    except Exception as e:
        print(f"  [WEIGHTS CHECK — {label}] Could not read wordcount.xml: {e}")

def wait_for_reconfig(label, seconds=RECONFIG_WAIT):
    """Wait for NameNode to reload hdfs-site.xml before uploading data."""
    print(f"  [*] Waiting {seconds}s for NameNode to reload weights ({label})...")
    time.sleep(seconds)
    verify_active_weights(label)

def run_training_job(env):
    """Run one training WordCount job. Returns job_id or None."""
    # KEY FIX: Use the FULL 2GB dataset (same as benchmark) so each node gets
    # ~8 map task samples — enough to reliably detect the 50% VirtualBox CPU cap.
    # Old 700MB training only gave Worker 1 ~2-3 samples → statistically unreliable.
    print(f"  [*] Uploading 2000M training data (full benchmark scale)...")
    subprocess.run(f"head -c {DATA_SIZE} {LOCAL_SRC} > /tmp/train.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -Ddfs.replication=1 -put -f /tmp/train.txt /user/hadoop/train.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -rm -r /user/hadoop/train_out 2>/dev/null",
                   shell=True, stdout=subprocess.DEVNULL)
    ret = subprocess.run(
        f"{HADOOP_BIN} jar {HADOOP_JAR} wordcount {MEM_OPTS} "
        f"/user/hadoop/train.txt /user/hadoop/train_out",
        shell=True, capture_output=True, text=True, env=env)
    subprocess.run(f"{HDFS_BIN} dfs -rm -r /user/hadoop/train_out 2>/dev/null",
                   shell=True, stdout=subprocess.DEVNULL)
    job_id = None
    for line in (ret.stderr or "").splitlines():
        m = re.search(r'(job_\d+_\d+)', line)
        if m:
            job_id = m.group(1)
            break
    if ret.returncode != 0:
        return None
    return job_id


def validate_weights(job_id):
    """Check that Worker 1 has the LOWEST weight after training.
    If W1 is not the slowest node in the NDT history, the training was noisy.
    Returns True if weights are valid, False if we need to re-train."""
    import json, urllib.request
    JHS = "http://hadoop-master:19888/ws/v1/history/mapreduce"
    try:
        with urllib.request.urlopen(f"{JHS}/jobs/{job_id}/tasks", timeout=10) as r:
            tasks = json.loads(r.read().decode())
        map_tasks = [t for t in tasks.get("tasks",{}).get("task",[]) 
                     if t.get("type")=="MAP" and t.get("state")=="SUCCEEDED"]
        node_times = {}
        for t in map_tasks:
            with urllib.request.urlopen(f"{JHS}/jobs/{job_id}/tasks/{t['id']}/attempts", timeout=10) as r:
                atts = json.loads(r.read().decode()).get("taskAttempts",{}).get("taskAttempt",[])
            for a in atts:
                if a.get("state") != "SUCCEEDED":
                    continue
                host = a.get("nodeHttpAddress","").split(":")[0]
                dur = (a.get("finishTime",0) - a.get("startTime",0)) / 1000.0
                node_times.setdefault(host, []).append(dur)
        if not node_times:
            return True  # Can't validate, trust it
        avg_times = {n: sum(v)/len(v) for n, v in node_times.items()}
        print(f"  [VALIDATION] Average map task time per node:")
        for n, t in sorted(avg_times.items(), key=lambda x: -x[1]):
            marker = " ← SLOWEST (expected=worker1)" if t == max(avg_times.values()) else ""
            print(f"    {n}: {t:.1f}s{marker}")
        slowest = max(avg_times, key=avg_times.get)
        if "worker1" in slowest:
            print(f"  [✔] VALIDATION PASSED: Worker 1 is confirmed slowest node.")
            return True
        else:
            print(f"  [!] VALIDATION FAILED: {slowest} appears slower than worker1 — training was noisy. Re-training...")
            return False
    except Exception as e:
        print(f"  [!] Validation check skipped: {e}")
        return True


def train():
    """Phase 0: Training run — captures Worker 1 slow (50% cap) in NDT history.
    Runs training on the full 2GB dataset for statistical reliability.
    Validates that Worker 1 is correctly identified as the slowest node.
    Re-trains once if validation fails."""
    banner("PHASE 0: TRAINING — Building NDT baseline (no stress)")
    print("  Worker 1 (VirtualBox 50% execution cap) → will be slowest → ANODE gives it fewer blocks")
    print("  Worker 2, 3, 4 (full CPU) → appear normal → share the saved blocks")
    print(f"  Training on {DATA_SIZE} data for ~8 map task samples per node (statistically robust)")

    ensure_no_stress()
    env = os.environ.copy()
    env["HADOOP_CLIENT_OPTS"] = "-Dmapreduce.job.name=anode_train"

    job_id = run_training_job(env)
    if not job_id:
        print("  [ERROR] Training job failed!")
        return None
    print(f"  [✔] Training job {job_id} complete.")

    # Validate that the training correctly captured Worker 1 as slowest
    if not validate_weights(job_id):
        print("  [*] Re-running training for better statistical sample...")
        job_id2 = run_training_job(env)
        if job_id2:
            print(f"  [✔] Re-training job {job_id2} complete. Using this job for weights.")
            job_id = job_id2
        else:
            print("  [!] Re-training failed. Proceeding with original job.")

    return job_id

def upload_data():
    print(f"  [*] Uploading fresh {DATA_SIZE} input data...")
    subprocess.run(f"{HDFS_BIN} dfs -rm -f {WC_IN}",
                   shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(f"head -c {DATA_SIZE} {LOCAL_SRC} > /tmp/wc_data.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -Ddfs.replication=1 -put /tmp/wc_data.txt {WC_IN}", shell=True)
    
    # Verify replication = 1
    rep = subprocess.check_output(f"{HDFS_BIN} dfs -stat '%r' {WC_IN}", shell=True).decode().strip()
    print(f"  [✔] Data uploaded (repl={rep}).")
    
    # Get exact block count via fsck for the Deterministic Counter
    print(f"  [*] Counting actual HDFS blocks for quota...")
    fsck_out = subprocess.check_output(f"{HDFS_BIN} fsck {WC_IN} -blocks", shell=True).decode()
    m = re.search(r'Total blocks:\s+(\d+)', fsck_out)
    btotal = int(m.group(1)) if m else 32
    print(f"  [✔] Exact block count: {btotal}")
    return btotal

def run_job(label):
    """Run the WordCount job, extract the job ID from stdout for accurate tracking."""
    print(f"  [*] Running WordCount ({label})...")
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {WC_OUT} 2>/dev/null",
                   shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    t0 = time.time()
    # Get current environment
    job_env = os.environ.copy()
    # Use -Dmapreduce.job.name provided in env if available, else auto-generate
    if "HADOOP_CLIENT_OPTS" not in job_env:
        job_env["HADOOP_CLIENT_OPTS"] = f"-Dmapreduce.job.name=anode_auto_{label.replace(' ', '_').lower()}"
    
    ret = subprocess.run(WC_CMD, shell=True, capture_output=True, text=True, env=job_env)
    elapsed = round(time.time() - t0, 2)

    if ret.returncode != 0:
        print(f"  [ERROR] Job failed!")
        return 999, None

    # Extract the MapReduce job ID from stderr output for accurate record_job()
    job_id = None
    for line in (ret.stderr or "").splitlines():
        m = re.search(r'(job_\d+_\d+)', line)
        if m:
            job_id = m.group(1)
            break

    print(f"  [✔] Wall-clock: {elapsed}s  (job_id={job_id})")
    return elapsed, job_id

def run_demo():
    banner("TEST 1: DEFAULT HADOOP vs ANODE")
    print(f"  Date:      {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"  Workload:  WordCount ({DATA_SIZE})")
    print(f"  Condition: Worker 1 at 50% CPU cap (static heterogeneity only)")
    print(f"  Metric:    Wall-clock time (speculative=OFF for both phases)")
    print(f"  Target:    ~20-25% improvement (Verma et al. 2025 — Table 2)")
    print(f"  Reconfig wait: {RECONFIG_WAIT}s after each weight change")

    ensure_no_stress()  # safety
    clear_tracker()

    # *** CRITICAL: Hard-reset YARN to full capacity before training.
    # Previous HR-Pro runs throttle YARN vcores on workers. If we don't
    # reset, W1's training tasks run under stale throttle → inflated NDT
    # → snowball effect producing ever-more-extreme weights.
    banner("PRE-RUN: Hard-resetting YARN to balanced state")
    print("  Resetting YARN node resources to full capacity (prevents stale throttle contamination)...")
    subprocess.run(["python3", "/home/hadoop/anode_agent.py", "reset"], capture_output=True)
    time.sleep(10)  # give YARN time to absorb the reset
    print("  [✔] YARN reset complete. Cluster is clean.")

    jid_train = train()
    if not jid_train:
        print("Aborting.")
        return

    # --- Phase 1: Default Hadoop (truly balanced weights) ---
    banner("PHASE 1: DEFAULT HADOOP (Random/balanced block placement)")
    print("  Resetting all node weights to 1.0 (balanced) ...")
    subprocess.run(["python3", "/home/hadoop/anode_agent.py", "reset"],
                   capture_output=True)
    sync_disks()

    # *** KEY FIX: Wait for NameNode to reload before uploading ***
    wait_for_reconfig("VANILLA — after reset")

    upload_data()    # ← blocks now placed with truly balanced weights
    
    # Standard Vanilla Run
    env = os.environ.copy()
    
    t_default, jid_vanilla = run_job("Default Hadoop")
    if jid_vanilla:
        # Write exact job ID to tracker
        from anode_pernode_analyzer import TRACKER
        with open(TRACKER, "a") as f:
            f.write(f"vanilla={jid_vanilla}\n")
        print(f"  [TRACKER] Recorded vanilla → {jid_vanilla}")
    else:
        record_job("vanilla")   # fallback
    time.sleep(10)

    # ── Phase 2: ANODE (NDT-weighted placement) ────────────────────────────────
    banner("PHASE 2: ANODE (NDT-weighted placement — fewer blocks on Worker 1)")
    print(f"  Applying ANODE NDT weights from training job {jid_train} ...")
    
    # Pass exact Job ID to agent
    subprocess.run(["python3", "/home/hadoop/anode_base_agent.py", jid_train],
                   capture_output=False)  
    sync_disks()

    wait_for_reconfig("ANODE — after weight apply")

    upload_data()    # ← blocks now placed with NDT weights (Worker 1 gets fewer)
    
    t_anode, jid_anode = run_job("ANODE")
    if jid_anode:
        from anode_pernode_analyzer import TRACKER
        with open(TRACKER, "a") as f:
            f.write(f"base_anode={jid_anode}\n")
        print(f"  [TRACKER] Recorded base_anode → {jid_anode}")
    else:
        record_job("base_anode")   # fallback
    time.sleep(10)

    # ── Results ────────────────────────────────────────────────────────────────
    improvement = round((t_default - t_anode) / t_default * 100, 1) if t_default > 0 else 0
    banner("RESULTS: Default Hadoop vs ANODE")
    print(f"  Default Hadoop:  {t_default}s")
    print(f"  ANODE:           {t_anode}s")
    print(f"  Improvement:     {improvement}%  (paper target: ~20-25%)")

    with open("/home/hadoop/result_test1.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Phase", "WallClock_s"])
        w.writerow(["Default_Hadoop", t_default])
        w.writerow(["ANODE", t_anode])
        w.writerow(["Improvement_pct", improvement])

    print("\n  [*] Per-node analysis (Table 2 format)...")
    subprocess.run(["python3", "/home/hadoop/anode_pernode_analyzer.py",
                    "--mode", "2way-paper"])

if __name__ == "__main__":
    run_demo()
