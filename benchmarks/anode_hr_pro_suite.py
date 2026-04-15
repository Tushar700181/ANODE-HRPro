import subprocess
import time
import sys
import os

# --- CONFIGURATION ---
INPUT_PATH = "/user/hadoop/single_big_input.txt"
OUTPUT_BASE = "/user/hadoop/output_baseline"
OUTPUT_OPT = "/user/hadoop/output_optimized"
JAR_PATH = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"

def run_command(cmd, desc):
    print(f"\n[*] {desc}...")
    start = time.time()
    subprocess.run(cmd, shell=True, check=True)
    return round(time.time() - start, 2)

def run_experiment(task):
    print(f"\n" + "="*60)
    print(f"🚀 STARTING COMPARISON: ANODE STATIC VS. ANODE HR-PRO")
    print("="*60)

    # --- PHASE 1: THE LEARNING RUN (BASELINE) ---
    # We force a 'reset' or use default weights to simulate the base ANODE
    subprocess.run(["python3", "anode_agent.py", "reset"], capture_output=True)
    subprocess.run(["hdfs", "dfs", "-rm", "-r", OUTPUT_BASE], capture_output=True)
    
    cmd_baseline = f"hadoop jar {JAR_PATH} {task} {INPUT_PATH} {OUTPUT_BASE}"
    time_baseline = run_command(cmd_baseline, "Executing PHASE 1: Baseline (Static ANODE)")

    # --- THE LEARNING INTERMISSION ---
    print("\n[*] Triggering HR-Pro Learning Phase...")
    profile = "io" if "tera" in task.lower() else "cpu"
    subprocess.run(["python3", "anode_improved_agent.py", "--health-profile", profile, task], capture_output=True)

    # --- PHASE 2: THE OPTIMIZED RUN (HR-PRO) ---
    # This calls your new 3-stage agent (Cleanup -> Health-Aware Sync -> Rebalance)
    print("\n[*] Initializing HR-Pro Environment...")
    profile = "io" if "tera" in task.lower() else "cpu"
    subprocess.run(["python3", "anode_improved_agent.py", "--health-profile", profile, task], capture_output=True)
    subprocess.run(["hdfs", "dfs", "-rm", "-r", OUTPUT_OPT], capture_output=True)

    cmd_optimized = f"hadoop jar {JAR_PATH} {task} {INPUT_PATH} {OUTPUT_OPT}"
    time_optimized = run_command(cmd_optimized, "Executing PHASE 2: Optimized (ANODE HR-Pro)")

    # --- FINAL COMPARISON ---
    improvement = round(((time_baseline - time_optimized) / time_baseline) * 100, 2)
    
    print("\n" + "="*60)
    print(f"📊 FINAL COMPARISON RESULTS: {task.upper()}")
    print("="*60)
    print(f"Static ANODE Baseline: {time_baseline}s")
    print(f"ANODE HR-Pro (Ours):   {time_optimized}s")
    print(f"NET IMPROVEMENT:       {improvement}%")
    print("="*60 + "\n")

if __name__ == "__main__":
    task_choice = sys.argv[1] if len(sys.argv) > 1 else "wordcount"
    run_experiment(task_choice)
