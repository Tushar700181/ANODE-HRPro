import subprocess, os, re, sys

def get_latest_job_id():
    cmd = "hdfs dfs -ls -R /user/hadoop/jobhistory/done | grep '.jhist' | tail -n 1 | awk '{print $8}'"
    try:
        path = subprocess.check_output(cmd, shell=True).decode().strip()
        match = re.search(r'job_\d+_\d+', path)
        return match.group(0) if match else None
    except: return None

def calculate_ci(workload_name):
    job_id = get_latest_job_id()
    if not job_id: 
        print("[!] No job found in history.")
        return

    xml_path = os.path.expanduser(f"~/{workload_name}.xml")
    print(f"ANODE [Profiling]: {workload_name} | Job: {job_id}")
    
    subprocess.run(f"mapred job -history all {job_id} > history_dump.txt", shell=True)

    with open("history_dump.txt", "r") as f:
        raw_text = f.read()

    host_ndts = {}

    # --- 1. EXTRACT GLOBAL METRICS FOR W(t) ---
    bytes_match = re.search(r'HDFS: Number of bytes read\s+\|\s*([\d,]+)', raw_text)
    maps_match = re.search(r'Launched map tasks\s+\|\s*[\d,]+\s*\|\s*[\d,]+\s*\|\s*([\d,]+)', raw_text)
    
    if bytes_match and maps_match:
        total_bytes = float(bytes_match.group(1).replace(',', ''))
        total_tasks = float(maps_match.group(1).replace(',', ''))
        W_T = total_bytes / total_tasks
        print(f"[*] Profiling Data: W(t) = {W_T:.2f} bytes per task")
    else:
        W_T = 128 * 1024 * 1024 # Fallback
        print("[!] Warning: Using default 128MB work weight.")

    # --- 2. PARSE TASK ATTEMPTS (WHITESPACE & MINUTES ROBUST) ---
    # Matches: (36sec) OR (1mins, 9sec) followed by whitespace and hostname
    pattern = r'\((\d+mins,\s+)?(\d+)sec\)\s*([a-zA-Z0-9-]+)'
    matches = re.findall(pattern, raw_text)

    for mins_str, secs_str, hostname in matches:
        if "worker" not in hostname: continue
        
        # Convert total execution time to seconds
        t_exec = float(secs_str)
        if mins_str:
            t_exec += float(re.search(r'\d+', mins_str).group()) * 60
        
        # Skip failed/killed tasks reporting 0s
        if t_exec <= 0: continue
            
        # Eq 1: NDT = Time / Work
        ndt_t = t_exec / W_T
        
        if hostname not in host_ndts: host_ndts[hostname] = []
        host_ndts[hostname].append(ndt_t)

    if not host_ndts:
        print("[!] No metrics found. Verify 'history_dump.txt' format.")
        return

    # --- 3. CALCULATE RAW CAPACITIES (Eq 2 & 3) ---
    raw_capacities = {}
    for host, ndt_list in host_ndts.items():
        avg_ndt = sum(ndt_list) / len(ndt_list)
        # Eq 3: Ci = 1 / avgNDT
        raw_capacities[host] = 1.0 / max(avg_ndt, 1e-12)

    # --- 4. RELATIVE NORMALIZATION (The "Sane Scale" Fix) ---
    # We scale the capacities so the cluster average is 1.0. 
    # This preserves paper ratios but keeps YARN happy.
    avg_raw_ci = sum(raw_capacities.values()) / len(raw_capacities)

    print("\n" + "="*60 + f"\n {workload_name.upper()} VERMA 2025 NORMALIZED ANALYSIS \n" + "="*60)
    
    final_capacities = {}
    for host, raw_ci in raw_capacities.items():
        # Normalized Ci ensures the ratios (e.g. Node A is 20% faster) are kept
        norm_ci = raw_ci / avg_raw_ci
        final_capacities[host] = round(norm_ci, 4)
        print(f" Node: {host:15} | Raw Ci: {raw_ci:12.2f} | Normalized Ci: {final_capacities[host]}")

    # Ensure all 3 workers have a value (default to 1.0 if no data)
    for w in ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3"]:
        if w not in final_capacities: final_capacities[w] = 1.0

    # Write to shared XML
    with open(xml_path, "w") as f:
        xml_data = ",".join([f"{h}:{c}" for h, c in final_capacities.items()])
        f.write(xml_data)
    
    print("="*60)
    print(f"[SUCCESS] {workload_name}.xml updated with normalized metrics.")

if __name__ == "__main__":
    calculate_ci(sys.argv[1] if len(sys.argv) > 1 else "wordcount")
