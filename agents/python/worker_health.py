import psutil
import sys

def get_resource_utilization(workload_type="default"):
    # Live load values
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
    
    print(get_resource_utilization(wtype))
