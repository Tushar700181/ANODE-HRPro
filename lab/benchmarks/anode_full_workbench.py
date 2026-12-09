import os
import subprocess
import time
import csv

# --- CONFIGURATION ---
JAR_PATH = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
MAHOUT_BIN = "/home/hadoop/apache-mahout-distribution-0.13.0/bin/mahout"
INPUT_PATH = "/user/hadoop/research_input"
CSV_FILE = "anode_master_results.csv"
MAPS = "32"

def run_cmd(cmd, shell=False):
    # We use shell=True for complex pipes and Mahout commands
    print(f"[*] Executing: {cmd if shell else ' '.join(cmd)}")
    return subprocess.run(cmd, shell=shell, capture_output=True, text=True)

def cleanup():
    print("[*] Cleaning HDFS workspace...")
    run_cmd(f"hdfs dfs -rm -r /user/hadoop/output_*", shell=True)
    run_cmd(f"hdfs dfs -rm -r /user/hadoop/out_*", shell=True)
    run_cmd(f"hdfs dfs -rm -r {INPUT_PATH}", shell=True)
    run_cmd(f"hdfs dfs -rm -r /user/hadoop/bayes_seq", shell=True) # Specific Bayes cleanup
    run_cmd(f"hdfs dfs -rm -r /user/hadoop/testdata", shell=True)

def log_result(task, baseline, anode, gain):
    file_exists = os.path.isfile(CSV_FILE)
    with open(CSV_FILE, "a", newline="") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(["Task", "Baseline_Sec", "ANODE_Sec", "Gain_Pct"])
        writer.writerow([task, round(baseline, 2), round(anode, 2), f"{round(gain, 2)}%"])

def execute_task(task_obj):
    task_name = task_obj["name"]
    gen_cmd = task_obj["gen"]
    run_cmd_template = task_obj["run"]
    
    print(f"\n{'='*60}\n>>> BENCHMARKING: {task_name.upper()} <<<\n{'='*60}")
    
    # PHASE 1: BASELINE
    cleanup()
    run_cmd(["python3", "anode_agent.py", "reset"])
    print(f"[*] Phase 1: Generating Baseline Data...")
    run_cmd(gen_cmd, shell=True)
    
    print(f"[*] Phase 1: Running Baseline Execution...")
    start = time.time()
    run_cmd(run_cmd_template.format(out=f"/user/hadoop/out_{task_name}_base"), shell=True)
    t_base = time.time() - start
    
    # PHASE 2: PROFILING
    print(f"[*] Phase 2: Analyzing Performance for {task_name}...")
    run_cmd(["python3", "generate_capacities.py", task_name])
    
    # PHASE 3: ADAPTIVE
    cleanup()
    run_cmd(["python3", "anode_agent.py", task_name])
    print(f"[*] Phase 3: Generating Weighted Data...")
    run_cmd(gen_cmd, shell=True)
    
    print(f"[*] Phase 3: Running Adaptive Execution...")
    start = time.time()
    run_cmd(run_cmd_template.format(out=f"/user/hadoop/out_{task_name}_anode"), shell=True)
    t_anode = time.time() - start
    
    # LOGGING
    gain = ((t_base - t_anode) / t_base) * 100
    log_result(task_name, t_base, t_anode, gain)
    print(f"\n[✔] {task_name.upper()} COMPLETE | Gain: {round(gain, 2)}%")

# --- WORKLOAD DEFINITIONS ---
tasks = [
    {
        "name": "wordcount",
        "gen": f"hadoop jar {JAR_PATH} teragen -Dmapreduce.job.maps={MAPS} 10000000 {INPUT_PATH}",
        "run": f"hadoop jar {JAR_PATH} wordcount -Dmapreduce.job.maps={MAPS} {INPUT_PATH} {{out}}"
    },
    {
        "name": "terasort",
        "gen": f"hadoop jar {JAR_PATH} teragen -Dmapreduce.job.maps={MAPS} 10000000 {INPUT_PATH}",
        "run": f"hadoop jar {JAR_PATH} terasort -Dmapreduce.job.maps={MAPS} {INPUT_PATH} {{out}}"
    },
    {
        "name": "sort",
        "gen": f"hadoop jar {JAR_PATH} randomtextwriter -Dmapreduce.job.maps={MAPS} {INPUT_PATH}",
        "run": f"hadoop jar {JAR_PATH} sort -Dmapreduce.job.maps={MAPS} {INPUT_PATH} {{out}}"
    },
    {
        "name": "sleep",
        "gen": f"hdfs dfs -mkdir -p {INPUT_PATH} && hdfs dfs -touchz {INPUT_PATH}/dummy",
        "run": f"hadoop jar {JAR_PATH} sleep -m {MAPS} -rt 1 -mt 10000"
    },
    {
        "name": "kmeans",
        "gen": f"{MAHOUT_BIN} org.apache.mahout.clustering.syntheticcontrol.canopy.Job",
        "run": f"{MAHOUT_BIN} org.apache.mahout.clustering.syntheticcontrol.kmeans.Job -Dmapreduce.job.maps={MAPS}"
    },
    {
        "name": "bayes",
        "gen": f"hdfs dfs -mkdir -p {INPUT_PATH} && hdfs dfs -put /home/hadoop/bayes_raw/* {INPUT_PATH}/",
        "run": f"{MAHOUT_BIN} seqdirectory -i {INPUT_PATH} -o /user/hadoop/bayes_seq && {MAHOUT_BIN} trainbayes -i /user/hadoop/bayes_seq -o {{out}} -Dmapreduce.job.maps={MAPS}"
    }
]

if __name__ == "__main__":
    if os.path.exists(CSV_FILE): os.remove(CSV_FILE)
    print(f"ANODE Full Workbench started at {time.strftime('%H:%M:%S')}")
    for t in tasks:
        try:
            execute_task(t)
        except Exception as e:
            print(f"[!] Error on {t['name']}: {e}")
