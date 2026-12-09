import os
import sys

import psutil

def pinned_core_utilization(interval=1.0):
    """CPU use of the cores this node is allowed to run on (its CPU affinity).

    Inside Docker, the overall CPU figure is the whole host's, so every
    container would report the same load. When each node is pinned to its own
    cores (docker-compose.bench.yml), the load on *those* cores is the node's
    own load. Works with cgroup v1 and v2.
    """
    cores = sorted(os.sched_getaffinity(0))
    per_core = psutil.cpu_percent(interval=interval, percpu=True)
    cpu = sum(per_core[c] for c in cores) / len(cores) / 100.0
    mem = psutil.virtual_memory().percent / 100.0
    io_wait = psutil.cpu_times_percent(interval=0.2).iowait / 100.0
    return cpu, mem, io_wait


def get_resource_utilization(workload_type="default", pinned=False):
    # Live load values
    if pinned:
        cpu, mem, io_wait = pinned_core_utilization()
    else:
        cpu = psutil.cpu_percent(interval=1) / 100.0
        mem = psutil.virtual_memory().percent / 100.0
        io_wait = psutil.cpu_times_percent().iowait / 100.0

    # Dynamic Weight selection based on Master's classification
    if workload_type == "cpu":
        # Math-Heavy Profile -> CPU bound calculation
        alpha, beta, gamma = 0.65, 0.30, 0.05
    elif workload_type == "io":
        # File-Copy Profile -> I/O bound calculation
        alpha, beta, gamma = 0.10, 0.20, 0.70
    else:
        # Default Ra-Stream Table 4 params
        alpha, beta, gamma = 0.50, 0.35, 0.15

    # Equation 1: Weighted combination
    total_r = (alpha * cpu) + (beta * mem) + (gamma * io_wait)
    
    return round(total_r, 4)

if __name__ == "__main__":
    wtype = "default"
    if len(sys.argv) > 1:
        if "--type" in sys.argv:
            try:
                idx = sys.argv.index("--type")
                wtype = sys.argv[idx + 1].lower()
            except IndexError:
                pass
    
    print(get_resource_utilization(wtype, pinned="--pinned" in sys.argv))
