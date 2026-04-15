import subprocess, time, csv, os, sys

# --- PATH CONFIGURATION ---
HADOOP_JAR = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
CSV_FILE = "anode_results_NOISY_NEIGHBOR.csv"
SABOTAGE_NODE = "hadoop-worker3"

# --- THE HARD-MODE FLAGS ---
# 1. Disable Speculation: Forces Hadoop to wait for the slow node.
SPEC_OFF = "-Dmapreduce.map.speculative=false -Dmapreduce.reduce.speculative=false -Dmapreduce.input.fileinputformat.split.maxsize=16777216"
# 3. Memory limits: Prevent 4GB requests on 3GB nodes
MEM_LIMITS = "-Dmapreduce.map.memory.mb=1024 -Dmapreduce.reduce.memory.mb=1536"

TASKS = {
    "wordcount": {
        "cmd": f"hadoop jar {HADOOP_JAR} wordcount {SPEC_OFF} {MEM_LIMITS} /user/hadoop/test_input_anode.txt /user/hadoop/out_wordcount",
        "input": "/user/hadoop/test_input_anode.txt",
        "local_src": "/home/hadoop/single_big_input.txt",
        "type": "upload"
    },
    "grep": {
        "cmd": f"hadoop jar {HADOOP_JAR} grep {SPEC_OFF} {MEM_LIMITS} /user/hadoop/test_input_anode.txt /user/hadoop/out_grep 'the'",
        "input": "/user/hadoop/test_input_anode.txt",
        "local_src": "/home/hadoop/single_big_input.txt",
        "type": "upload"
    },
    "terasort": {
        "gen_cmd": f"hadoop jar {HADOOP_JAR} teragen {MEM_LIMITS} 20000000 /user/hadoop/tera_in_anode",
        "cmd": f"hadoop jar {HADOOP_JAR} terasort {SPEC_OFF} {MEM_LIMITS} /user/hadoop/tera_in_anode /user/hadoop/out_terasort",
        "input": "/user/hadoop/tera_in_anode",
        "type": "gen"
    }
}

def start_sabotage():
    print(f"\n[!] INJECTING EXTREME HERO-LEVEL SABOTAGE on {SABOTAGE_NODE}...")
    # 35 'yes' processes + 8 parallel 'dd' loops
    cmd = f"ssh {SABOTAGE_NODE} 'nohup timeout 1200s bash -c \"(for i in {{1..35}}; do yes > /dev/null & done); for i in {{1..8}}; do (while true; do dd if=/dev/zero of=/tmp/test_io_$i bs=1M count=512 oflag=direct; rm /tmp/test_io_$i; done &) done\" &'"
    subprocess.Popen(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(10)

def stop_sabotage():
    print(f"[!] LIFTING SABOTAGE from {SABOTAGE_NODE}...")
    subprocess.run(f"ssh {SABOTAGE_NODE} 'pkill yes; pkill dd'", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)

def manage_janitor(start=True):
    if start:
        print("[*] STARTING: ANODE Zombie Janitor Daemon...")
        subprocess.Popen("nohup python3 /home/hadoop/anode_janitor.py > /dev/null 2>&1 &", shell=True)
    else:
        print("[*] STOPPING: ANODE Zombie Janitor Daemon...")
        subprocess.run("pkill -f anode_janitor.py", shell=True)

def run_job(cmd):
    start = time.time()
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"\n[❌] JOB FAILED! Error:\n{result.stderr}")
        return 999 
    return round(time.time() - start, 2)

def force_reupload(local_src, hdfs_dest):
    print(f"    [*] Data Locality Optimization: Re-uploading {hdfs_dest}...")
    subprocess.run(f"hdfs dfs -rm -r {hdfs_dest} 2>/dev/null", shell=True)
    subprocess.run(f"hdfs dfs -put {local_src} {hdfs_dest}", shell=True)

def execute_marathon():
    if not os.path.exists(CSV_FILE):
        with open(CSV_FILE, 'w', newline='') as f:
            csv.writer(f).writerow(["Workload", "Baseline_s", "HR_Pro_s", "Gain_pct"])

    print(f"\n🚀 STARTING THE THESIS-HERO MARATHON (V2)\n" + "="*50)
    manage_janitor(start=True)
    time.sleep(2)

    for name, task_info in TASKS.items():
        print(f"\n[▶] {name.upper()}")
        out_dir = "/user/hadoop/out_" + name
        cmd = task_info["cmd"]
        hdfs_input = task_info["input"]

        # 1. BASELINE
        print(f"    - Phase 1: Running Baseline (Health-Blind)...")
        subprocess.run(f"hdfs dfs -rm -r {out_dir} 2>/dev/null", shell=True)
        subprocess.run(["python3", "anode_agent.py", "reset"], capture_output=True)
        
        if task_info["type"] == "upload":
            force_reupload(task_info["local_src"], hdfs_input)
        else:
            print(f"    [*] Generating Baseline Data (TeraGen)...")
            subprocess.run(f"hdfs dfs -rm -r {hdfs_input} 2>/dev/null", shell=True)
            subprocess.run(task_info["gen_cmd"], shell=True)
        
        start_sabotage()
        t_base = run_job(cmd)
        stop_sabotage()

        print(f"    [*] Phase 2 Cool-down (Clearing Caches)...")
        time.sleep(60)

        # 2. HR-PRO
        print(f"    - Phase 2: Running HR-Pro (Precision Throttling)...")
        subprocess.run(f"hdfs dfs -rm -r {out_dir} 2>/dev/null", shell=True)
        
        start_sabotage()
        # Explicitly choose health profile per benchmark class
        profile = "io" if name == "terasort" else "cpu"
        subprocess.run(["python3", "anode_improved_agent.py", "--health-profile", profile, name], capture_output=True)
        
        if task_info["type"] == "upload":
            force_reupload(task_info["local_src"], hdfs_input)
        else:
            print(f"    [*] Generating Precision Data (TeraGen)...")
            subprocess.run(f"hdfs dfs -rm -r {hdfs_input} 2>/dev/null", shell=True)
            subprocess.run(task_info["gen_cmd"], shell=True)
        
        t_pro = run_job(cmd)
        stop_sabotage()

        if t_base == 999 or t_pro == 999:
            gain = "ERROR"
        else:
            gain = round(((t_base - t_pro) / t_base) * 100, 2)
            
        print(f"    [✔] Base: {t_base}s | Pro: {t_pro}s | Gain: {gain}%")
        with open(CSV_FILE, 'a', newline='') as f:
            csv.writer(f).writerow([name, t_base, t_pro, gain])
    
    manage_janitor(start=False)
    subprocess.run(["python3", "anode_agent.py", "reset"], capture_output=True)
    print("\n[✔] MARATHON COMPLETE. Check anode_results_NOISY_NEIGHBOR.csv")

if __name__ == "__main__":
    execute_marathon()
