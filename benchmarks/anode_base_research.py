import os
import subprocess
import time
import csv
import sys

# --- CONFIGURATION ---
HADOOP_JAR = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
INPUT_PATH = "/user/hadoop/single_big_input.txt"
CSV_FILE = "anode_research_data.csv"

def run_cmd(command):
    print(f"[*] Executing: {' '.join(command)}")
    return subprocess.run(command, capture_output=True, text=True)

def perform_full_experiment(task_name):
    print(f"\n{'='*60}\n🚀 STARTING FULL ANODE EXPERIMENT: {task_name}\n{'='*60}")
    
    # --- PHASE 1: BASELINE DISCOVERY ---
    print("\n[STEP 1] Generating Baseline (Uniform)...")
    run_cmd(["python3", "anode_agent.py", "reset"])
    
    # We must generate the data in UNIFORM mode first for a fair baseline
    run_cmd(["hdfs", "dfs", "-rm", "-r", INPUT_PATH])
    run_cmd(["hadoop", "jar", HADOOP_JAR, "teragen", "-Dmapreduce.job.maps=32", "10000000", INPUT_PATH])
    
    start_b = time.time()
    run_cmd(["hadoop", "jar", HADOOP_JAR, task_name, "-Dmapreduce.job.maps=32", INPUT_PATH, f"/user/hadoop/out_{task_name}_base"])
    baseline_time = time.time() - start_b
    
    print(f"[SUCCESS] Baseline Time: {round(baseline_time, 2)}s")

    # --- PHASE 2: CAPACITY PROFILING ---
    print("\n[STEP 2] Generating Capacity Profile...")
    run_cmd(["python3", "generate_capacities.py", task_name])

    # --- PHASE 3: ADAPTIVE DATA PLACEMENT ---
    print("\n[STEP 3] Re-balancing Data (Adaptive Placement)...")
    # Sync weights so HDFS knows where to put the new blocks
    run_cmd(["python3", "anode_agent.py", task_name])
    # Delete old data and RE-GENERATE while weights are active
    run_cmd(["hdfs", "dfs", "-rm", "-r", INPUT_PATH])
    run_cmd(["hadoop", "jar", HADOOP_JAR, "teragen", "-Dmapreduce.job.maps=32", "10000000", INPUT_PATH])

    # --- PHASE 4: ADAPTIVE EXECUTION ---
    print("\n[STEP 4] Running Optimized Job...")
    start_a = time.time()
    run_cmd(["hadoop", "jar", HADOOP_JAR, task_name, "-Dmapreduce.job.maps=32", INPUT_PATH, f"/user/hadoop/out_{task_name}_anode"])
    adaptive_time = time.time() - start_a
    
    # --- PHASE 5: COMPARISON & LOGGING ---
    improvement = ((baseline_time - adaptive_time) / baseline_time) * 100
    print(f"\n{'='*60}\n📊 RESULTS FOR {task_name}\n{'='*60}")
    print(f"Baseline: {round(baseline_time, 2)}s | ANODE: {round(adaptive_time, 2)}s")
    print(f"Final Improvement: {round(improvement, 2)}%")
    
    log_results(task_name, baseline_time, adaptive_time, improvement)

def log_results(task, t1, t2, pct):
    with open(CSV_FILE, "a") as f:
        writer = csv.writer(f)
        writer.writerow([time.strftime("%Y-%m-%d %H:%M"), task, round(t1, 2), round(t2, 2), f"{round(pct, 2)}%"])

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python3 anode_full_experiment.py [wordcount|sort|terasort]")
    else:
        perform_full_experiment(sys.argv[1])
