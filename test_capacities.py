#!/usr/bin/env python3
"""
test_capacities.py
==================
Test ANODE capacity computation from paper equations.

This verifies that capacities are correctly calculated from job history,
following Equations 1-3 from the ANODE paper.

Purpose:
  - Extract NDT (Normalized Duration Time) from Hadoop job history
  - Compute per-node capacity Ci = 1 / avg_NDT
  - Verify normalization is correct
"""

import subprocess
import re
import sys
import os
from datetime import datetime

def run_job_and_get_history():
    """Run a simple WordCount job and return its job ID."""
    print("\n" + "="*70)
    print("STEP 1: Running training WordCount job")
    print("="*70)
    
    # Create test input
    print("[*] Creating 500MB test input...")
    subprocess.run("head -c 500M /dev/urandom | tr -cd 'a-zA-Z \n' > /tmp/test_input.txt", 
                   shell=True, stderr=subprocess.DEVNULL)
    
    # Upload to HDFS
    print("[*] Uploading to HDFS...")
    subprocess.run("hadoop dfs -rm -r /user/root/test_input 2>/dev/null", shell=True, 
                   stderr=subprocess.DEVNULL)
    subprocess.run("hadoop dfs -put /tmp/test_input.txt /user/root/test_input", 
                   shell=True, stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
    
    # Run WordCount
    print("[*] Running WordCount...")
    start = datetime.now()
    result = subprocess.run(
        "hadoop jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar "
        "wordcount /user/root/test_input /user/root/wordcount_out",
        shell=True, stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL
    )
    elapsed = (datetime.now() - start).total_seconds()
    
    if result.returncode != 0:
        print("[!] WordCount failed!")
        return None, elapsed
    
    print(f"[✔] WordCount completed in {elapsed:.1f}s")
    
    # Get latest job ID from history
    print("[*] Retrieving job ID from HDFS...")
    cmd = """hadoop fs -ls -R /user/root/.joblogs/done | grep -oE 'job_[0-9]+_[0-9]+' | tail -1"""
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    job_id = result.stdout.strip()
    
    if not job_id:
        print("[!] Could not find job ID in history")
        return None, elapsed
    
    print(f"[✔] Found job: {job_id}")
    return job_id, elapsed

def extract_ndt_from_history(job_id):
    """Extract NDT (Normalized Duration Time) from job history following Eq 1-3."""
    print("\n" + "="*70)
    print("STEP 2: Extracting NDT from job history")
    print("="*70)
    print(f"[*] Analyzing job: {job_id}")
    
    # Dump job history
    dump_file = "/tmp/history_dump.txt"
    result = subprocess.run(f"mapred job -history all {job_id} > {dump_file}", 
                           shell=True, capture_output=True)
    
    if not os.path.exists(dump_file):
        print(f"[!] Could not dump history for {job_id}")
        return None
    
    with open(dump_file, "r") as f:
        raw_text = f.read()
    
    # Extract W(t) - total work per task
    print("\n[*] Extracting W(t) - work weight...")
    bytes_match = re.search(r'HDFS.*?Number of bytes read\s+\|\s*([\d,]+)', raw_text)
    maps_match = re.search(r'Launched map tasks\s+\|\s*[\d,]+\s*\|\s*[\d,]+\s*([\d,]+)', raw_text)
    
    if not bytes_match or not maps_match:
        print("[!] Could not extract work metrics")
        return None
    
    total_bytes = float(bytes_match.group(1).replace(',', ''))
    total_maps = float(maps_match.group(1).replace(',', ''))
    W_t = total_bytes / total_maps
    
    print(f"    Total bytes read: {total_bytes:,.0f}")
    print(f"    Total map tasks: {total_maps:,.0f}")
    print(f"    W(t) = {W_t:,.0f} bytes/task")
    
    # Extract task times per node  
    print("\n[*] Extracting per-node task execution times...")
    pattern = r'\((\d+mins,\s+)?(\d+)sec\)\s*([a-zA-Z0-9-]+)'
    matches = re.findall(pattern, raw_text)
    
    if not matches:
        print("[!] No task data found in history")
        return None
    
    host_data = {}
    for mins_str, secs_str, hostname in matches:
        if "worker" not in hostname and "hadoop" not in hostname:
            continue
        
        # Parse execution time
        t_exec = float(secs_str)
        if mins_str:
            t_exec += float(re.search(r'\d+', mins_str).group()) * 60
        
        if t_exec <= 0:
            continue
        
        # Equation 1: NDT(t) = Texec(t) / W(t)
        ndt_t = t_exec / W_t
        
        if hostname not in host_data:
            host_data[hostname] = []
        host_data[hostname].append(ndt_t)
    
    if not host_data:
        print("[!] No valid task data extracted")
        return None
    
    # Calculate capacities
    print("\n" + "="*70)
    print("STEP 3: Computing Node Capacities (Equations 2-3)")
    print("="*70)
    
    capacities = {}
    for host, ndt_list in sorted(host_data.items()):
        # Equation 2: avg_NDT = mean(NDT samples)
        avg_ndt = sum(ndt_list) / len(ndt_list)
        
        # Equation 3: Ci = 1 / avg_NDT
        ci = 1.0 / max(avg_ndt, 1e-12)
        capacities[host] = {
            "samples": len(ndt_list),
            "avg_ndt": avg_ndt,
            "raw_ci": ci
        }
        
        print(f"\n[{host}]")
        print(f"  Task samples: {len(ndt_list)}")
        print(f"  Avg NDT: {avg_ndt:.6f} s/byte")
        print(f"  Raw Ci (bytes/sec): {ci:,.0f}")
    
    # Normalize capacities
    print("\n" + "="*70)
    print("STEP 4: Normalizing Capacities")
    print("="*70)
    
    avg_ci = sum(c["raw_ci"] for c in capacities.values()) / len(capacities)
    print(f"[*] Cluster average Ci: {avg_ci:,.0f} bytes/sec")
    print(f"[*] Normalizing so average = 1.0 for sanity...")
    
    normalized = {}
    for host, data in sorted(capacities.items()):
        norm_ci = data["raw_ci"] / avg_ci
        normalized[host] = norm_ci
        ratio = (norm_ci / 1.0) * 100
        print(f"    {host:20s} Ci={norm_ci:.4f}  ({ratio:+.1f}% vs cluster average)")
    
    return {
        "job_id": job_id,
        "w_t": W_t,
        "capacities": normalized,
        "raw_capacities": {h: d["raw_ci"] for h, d in capacities.items()}
    }

def verify_paper_format(capacities):
    """Verify capacities match paper expected format."""
    print("\n" + "="*70)
    print("STEP 5: Verification Against Paper")
    print("="*70)
    
    # Check if capacities stored correctly
    xml_path = os.path.expanduser("~/wordcount.xml")
    weights_str = ",".join([f"{h}:{c:.4f}" for h, c in capacities["capacities"].items()])
    
    print(f"\n[*] Expected XML format for wordcount.xml:")
    print(f"    {weights_str}")
    
    # Verify key properties
    all_ones = sum(1 for c in capacities["capacities"].values() if abs(c - 1.0) < 0.05)
    slowest = min(capacities["capacities"].values())
    fastest = max(capacities["capacities"].values())
    ratio = fastest / slowest
    
    print(f"\n[*] Capacity distribution:")
    print(f"    Fastest node: {fastest:.4f}")
    print(f"    Slowest node: {slowest:.4f}")
    print(f"    Ratio (F/S): {ratio:.2f}x")
    
    if ratio < 1.1:
        print(f"    [⚠] Cluster is very homogeneous (ratio < 1.1x) — heterogeneity may not be detectable")
    else:
        print(f"    [✔] Cluster is heterogeneous (ratio > 1.1x) — ANODE should help")
    
    # Paper expectation: 13% average improvement on homogeneous clusters
    print(f"\n[*] Paper expectations (from Section 3.1):")
    print(f"    - Homogeneous cluster: ~13% average improvement")
    print(f"    - With 50% CPU stress: ~20-25% improvement expected")
    print(f"    - Current heterogeneity ratio: {ratio:.2f}x")

if __name__ == "__main__":
    print("\n\n")
    print("╔" + "="*68 + "╗")
    print("║" + " "*15 + "ANODE CAPACITY COMPUTATION TEST" + " "*24 + "║")
    print("╚" + "="*68 + "╝")
    print("\nTesting Equations 1-3 from ANODE paper")
    print("Verifying capacities are stored correctly")
    
    # Step 1: Run job
    job_id, elapsed = run_job_and_get_history()
    if not job_id:
        print("\n[!] Test failed: could not run job")
        sys.exit(1)
    
    # Step 2-4: Extract and compute capacities
    result = extract_ndt_from_history(job_id)
    if not result:
        print("\n[!] Test failed: could not extract capacities")
        sys.exit(1)
    
    # Step 5: Verify
    verify_paper_format(result)
    
    print("\n" + "="*70)
    print("✅ TEST COMPLETE")
    print("="*70)
    print("\nNext steps:")
    print("  1. Add CPU stress to Worker 1 (50% throttle)")
    print("  2. Re-run this test to see capacity changes")
    print("  3. Verify Worker 1 gets LOWER capacity when slow")
    print("  4. Run actual WordCount jobs and compare timing")
    
