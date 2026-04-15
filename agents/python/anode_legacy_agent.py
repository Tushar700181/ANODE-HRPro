import sys
import subprocess

# --- CONFIGURATION ---
# Base ANODE handles weights, but not throttling or workload-profiles

def get_node_health(node):
    """Retrieves generic R-value from the worker (No workload profile)"""
    try:
        # Note: No --type argument for Legacy ANODE
        cmd = f"ssh {node} 'python3 /home/hadoop/worker_health.py'"
        output = subprocess.check_output(cmd, shell=True).decode().strip()
        return float(output)
    except:
        return 1.0

def calculate_base_weights():
    nodes = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3", "hadoop-worker4"]
    weights = {}
    
    print(f"[*] Base ANODE: Calculating Generic Health Weights...")
    for node in nodes:
        r = get_node_health(node)
        # Standard ANODE weight is inverse of health (scaled)
        # We'll use the same thresholding but NO YARN throttling
        weight = 0.2 if r > 0.8 else 1.0
        weights[node] = weight
        print(f"    - {node}: R={r:.2f} | Weight={weight}")
        
    return weights

def apply_hdfs_only(weights, task_type):
    """Updates HDFS weights directly without calling the YARN enforcer"""
    weights_str = ",".join([f"{k}:{v}" for k, v in weights.items()])
    print(f"[*] Base ANODE: Applying HDFS weights for {task_type}...")
    
    # Update only hdfs-site.xml via the agent's core function
    # We call anode_agent with 'no-yarn' if we want, or just re-implement
    import os
    with open(f"/home/hadoop/{task_type}.xml", "w") as f:
        f.write(weights_str)
        
    # Trigger HDFS reconfiguration only (No YARN)
    subprocess.run(f"python3 /home/hadoop/anode_agent.py {task_type}", shell=True)

if __name__ == "__main__":
    task_type = sys.argv[1] if len(sys.argv) > 1 else "default"
    weights = calculate_base_weights()
    apply_hdfs_only(weights, task_type)
    print("[✔] Base ANODE Weights Applied (HDFS Only).")
