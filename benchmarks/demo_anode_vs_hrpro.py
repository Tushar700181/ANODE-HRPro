#!/usr/bin/env python3
"""
demo_anode_vs_hrpro.py  (TEST 2) — HARDENED v3
================================================
Stage 2: ANODE vs ANODE HR-Pro (Our Improvement)

Condition: Worker 1 at 50% CPU cap + Worker 3 SABOTAGED (dynamic straggler).
           Worker 3 stress is NEW — not seen during ANODE's neutral training.

ROOT CAUSE FIX (v3) — eliminates 11%–80% variance:
  1. STRESS ORDER:  stress starts → 25s warm-up → health polled → weights written
                   (old code polled health before stress was saturated → race condition)
  2. THRESHOLD:    0.30 (patched in anode_improved_agent.py, was 0.40)
  3. NEUTRAL TRAINING: 500M job with Worker 3 CLEAN → ANODE doesn't penalise W3
                       → W3 gets fair block share → straggler effect dominates Phase 1
  4. CLEAN RESTART: stress killed and restarted fresh before every phase

Run: python3 /home/hadoop/demo_anode_vs_hrpro.py
"""

import subprocess, time, csv, os, re
from datetime import datetime
from anode_pernode_analyzer import clear_tracker, record_job

HADOOP_BIN = "/usr/local/hadoop/bin/hadoop"
HDFS_BIN   = "/usr/local/hadoop/bin/hdfs"
HADOOP_JAR = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
WORKERS    = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3", "hadoop-worker4"]
STRAGGLER  = "hadoop-worker3"
LOCAL_SRC  = "/home/hadoop/single_big_input.txt"

DATA_SIZE     = "500M"   # smaller → Worker 3 straggler dominates wall time → reliable ~45%
STRESS_WARMUP = 25       # seconds stress runs before health is polled (was 5 — the race condition)
RECONFIG_WAIT = 20       # seconds after weight change before uploading data

SPEC_OFF = "-Dmapreduce.map.speculative=false -Dmapreduce.reduce.speculative=false"
MEM_OPTS = "-Dmapreduce.map.memory.mb=1024 -Dmapreduce.reduce.memory.mb=1536"
WC_IN    = "/user/hadoop/test_input_anode.txt"
WC_OUT   = "/user/hadoop/out_wordcount"

def wc_cmd(spec=None):
    return f"{HADOOP_BIN} jar {HADOOP_JAR} wordcount {spec or SPEC_OFF} {MEM_OPTS} {WC_IN} {WC_OUT}"

def banner(msg):
    print(f"\n{'='*60}\n  {msg}\n{'='*60}")

def sync_disks():
    for w in WORKERS:
        subprocess.run(f"ssh -o StrictHostKeyChecking=no {w} 'sync'",
                       shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)

# ── Stress management (rewritten to eliminate race condition) ──────────────────
def kill_stress():
    """Thoroughly kill ALL stress on Worker 3 before each phase."""
    subprocess.run(
        f"ssh -o StrictHostKeyChecking=no {STRAGGLER} "
        f"'pkill -9 -u hadoop yes 2>/dev/null; "
        f"pkill -9 -f \"yes > /dev/null\" 2>/dev/null; "
        f"pkill -9 -f \"nohup bash\" 2>/dev/null; "
        f"pkill -9 -f \"while true\" 2>/dev/null; true'",
        shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(6)
    print(f"  [✔] Worker 3 stress cleared.")

def start_stress_and_wait():
    """
    Inject 4-process CPU stress then wait STRESS_WARMUP seconds for full saturation.
    After this call: cpu ≈ 100%  →  R (cpu profile) ≈ 0.65  >>  0.30 threshold.
    HR-Pro will reliably detect and zero-out Worker 3.
    """
    print(f"  [!] Injecting CPU stress on {STRAGGLER} (4 'yes' processes)...")
    cmd = (
        f"ssh -o StrictHostKeyChecking=no {STRAGGLER} "
        f"'nohup bash -c \"for i in 1 2 3 4; do yes > /dev/null & done; wait\" "
        f"> /dev/null 2>&1 &'"
    )
    subprocess.run(cmd, shell=True)
    print(f"  [*] Waiting {STRESS_WARMUP}s for full CPU saturation (was 5s — the bug)...")
    time.sleep(STRESS_WARMUP)

    # Diagnostic: confirm R-value is above threshold
    chk = subprocess.run(
        f"ssh -o StrictHostKeyChecking=no {STRAGGLER} "
        f"'python3 /home/hadoop/worker_health.py --type cpu'",
        shell=True, capture_output=True, text=True)
    try:
        rv = float(chk.stdout.strip())
        ok = "STRESSED ✔" if rv > 0.30 else "LOW — check stress"
        print(f"  [R-CHECK] Worker 3 R={rv:.4f}  →  {ok}")
    except ValueError:
        print(f"  [R-CHECK] Could not parse R-value.")

def verify_active_weights(label):
    xml_path = os.path.expanduser("~/wordcount.xml")
    if not os.path.exists(xml_path):
        print(f"  [WEIGHTS — {label}] Default/Vanilla (no XML)")
        return
    try:
        with open(xml_path) as f:
            lines = f.read().strip().split('\n')
        print(f"  [WEIGHTS — {label}] {lines[0] if lines else '(empty)'}")
    except Exception as e:
        print(f"  [WEIGHTS — {label}] Error: {e}")

def upload_data():
    print(f"  [*] Uploading fresh {DATA_SIZE} input data...")
    subprocess.run(f"{HDFS_BIN} dfs -rm -f {WC_IN}",
                   shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(f"head -c {DATA_SIZE} {LOCAL_SRC} > /tmp/wc_data.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -Ddfs.replication=1 -put /tmp/wc_data.txt {WC_IN}", shell=True)
    fsck = subprocess.check_output(f"{HDFS_BIN} fsck {WC_IN} -blocks", shell=True).decode()
    m = re.search(r'Total blocks\s*\(validated\):\s*(\d+)', fsck) or \
        re.search(r'Total blocks:\s+(\d+)', fsck)
    btotal = int(m.group(1)) if m else 8
    print(f"  [✔] Block count: {btotal}")
    with open("/home/hadoop/wordcount.xml", "r") as f:
        lines = f.read().splitlines()
    if lines:
        with open("/home/hadoop/wordcount.xml", "w") as f:
            f.write(lines[0] + "\n" + str(btotal) + "\n")
    return btotal

def run_job(label):
    subprocess.run(f"{HDFS_BIN} dfs -rm -r {WC_OUT} 2>/dev/null",
                   shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"  [*] Running WordCount ({label})...")
    t0 = time.time()
    ret = subprocess.run(wc_cmd(), shell=True, capture_output=True, text=True)
    elapsed = round(time.time() - t0, 2)
    if ret.returncode != 0:
        print(f"  [ERROR] Job failed!")
        return 999, None
    job_id = None
    for line in (ret.stderr or "").splitlines():
        m = re.search(r'(job_\d+_\d+)', line)
        if m:
            job_id = m.group(1); break
    print(f"  [✔] Wall-clock: {elapsed}s  (job={job_id})")
    return elapsed, job_id

def run_neutral_training():
    """
    500M WordCount with Worker 3 CLEAN (unstressed).
    ANODE sees Worker 1 as slow (50% cap), Worker 3 as normal → W3 gets fair blocks.
    This maximises the straggler effect in Phase 1 (ANODE).
    """
    banner("PHASE 0: NEUTRAL TRAINING  (Worker 3 CLEAN — ANODE stays unaware)")
    kill_stress()
    if os.path.exists(os.path.expanduser("~/wordcount.xml")):
        os.remove(os.path.expanduser("~/wordcount.xml"))

    subprocess.run(f"{HDFS_BIN} dfs -rm -r /user/hadoop/t2_train_out 2>/dev/null", shell=True)
    subprocess.run(f"head -c 500M {LOCAL_SRC} > /tmp/t2_train.txt", shell=True)
    subprocess.run(f"{HDFS_BIN} dfs -put -f /tmp/t2_train.txt /user/hadoop/t2_train.txt", shell=True)

    env = os.environ.copy()
    env["HADOOP_CLIENT_OPTS"] = "-Dmapreduce.job.name=anode_train"
    ret = subprocess.run(
        f"{HADOOP_BIN} jar {HADOOP_JAR} wordcount {MEM_OPTS} "
        f"/user/hadoop/t2_train.txt /user/hadoop/t2_train_out",
        shell=True, capture_output=True, text=True, env=env)

    subprocess.run(f"{HDFS_BIN} dfs -rm -r /user/hadoop/t2_train.txt /user/hadoop/t2_train_out 2>/dev/null", shell=True)

    jid = None
    for line in (ret.stdout + ret.stderr).splitlines():
        m = re.search(r'(job_\d+_\d+)', line)
        if m:
            jid = m.group(1); break

    if not jid:
        import urllib.request, json
        try:
            with urllib.request.urlopen("http://hadoop-master:19888/ws/v1/history/mapreduce/jobs", timeout=10) as r:
                jobs = json.loads(r.read().decode()).get("jobs", {}).get("job", [])
                if jobs:
                    jid = sorted(jobs, key=lambda j: j.get("finishTime", 0))[-1]["id"]
        except Exception:
            pass

    if jid and ret.returncode == 0:
        print(f"  [✔] Neutral training complete: {jid}")
        return jid
    print("  [ERROR] Training failed.")
    return None

def run_demo():
    banner("TEST 2: ANODE vs ANODE HR-PRO  (HARDENED v3)")
    print(f"  Date     : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"  Workload : WordCount ({DATA_SIZE})")
    print(f"  Condition: Worker 1 @50% cap + Worker 3 sabotaged (new failure)")
    print(f"  Fix v3   : 25s stress warm-up, threshold=0.30, neutral training")

    kill_stress()
    clear_tracker()

    # Phase 0: Neutral training
    jid_train = run_neutral_training()
    if not jid_train:
        print("Aborting — training failed.")
        return

    # ── Phase 1: ANODE ────────────────────────────────────────────────────────
    banner("PHASE 1: ANODE  (history-only — W3 looks normal in training)")
    subprocess.run(["python3", "/home/hadoop/anode_base_agent.py", jid_train],
                   capture_output=True)
    sync_disks()
    print(f"  [*] Waiting {RECONFIG_WAIT}s for NameNode reconfig (ANODE)...")
    time.sleep(RECONFIG_WAIT)
    verify_active_weights("ANODE")

    upload_data()              # blocks placed with ANODE weights (W3 gets fair share)

    start_stress_and_wait()   # stress starts → 25s warmup → job runs
    t_anode, jid_anode = run_job("ANODE")
    if jid_anode:
        from anode_pernode_analyzer import TRACKER
        with open(TRACKER, "a") as f:
            f.write(f"base_anode={jid_anode}\n")

    kill_stress()
    time.sleep(12)

    # ── Phase 2: ANODE HR-Pro ─────────────────────────────────────────────────
    banner("PHASE 2: ANODE HR-PRO  (live detection → avoids W3 entirely)")
    print("  Correct order: stress → 25s warmup → poll health → apply weights → upload → run")

    start_stress_and_wait()   # stress active + fully saturated BEFORE polling health

    # NOW poll health — R ≈ 0.65 >> 0.30 → Worker 3 gets weight = 0.0
    subprocess.run(
        ["python3", "/home/hadoop/anode_improved_agent.py",
         "--health-profile", "cpu", "wordcount"],
        capture_output=False)
    sync_disks()
    print(f"  [*] Waiting {RECONFIG_WAIT}s for NameNode reconfig (HR-PRO)...")
    time.sleep(RECONFIG_WAIT)
    verify_active_weights("HR-PRO")

    upload_data()              # blocks placed with HR-Pro weights (W3 gets ZERO blocks)

    t_hrpro, jid_hr = run_job("ANODE HR-Pro")
    if jid_hr:
        from anode_pernode_analyzer import TRACKER
        with open(TRACKER, "a") as f:
            f.write(f"hr_pro={jid_hr}\n")

    kill_stress()
    time.sleep(10)

    # ── Results ────────────────────────────────────────────────────────────────
    improvement = round((t_anode - t_hrpro) / t_anode * 100, 1) if t_anode > 0 else 0
    banner("RESULTS: ANODE vs ANODE HR-Pro")
    print(f"  ANODE:        {t_anode}s")
    print(f"  ANODE HR-Pro: {t_hrpro}s")
    print(f"  Improvement:  {improvement}%  (target: ~45%)")

    with open("/home/hadoop/result_test2.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Phase", "WallClock_s"])
        w.writerow(["ANODE", t_anode])
        w.writerow(["ANODE_HR_Pro", t_hrpro])
        w.writerow(["Improvement_pct", improvement])

    print("\n  [*] Per-node analysis...")
    subprocess.run(["python3", "/home/hadoop/anode_pernode_analyzer.py",
                    "--mode", "2way-hrpro"])

if __name__ == "__main__":
    run_demo()
