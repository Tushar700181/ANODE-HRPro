import re
from collections import Counter

# === INPUTS (update if needed) ===
log_file = "logs_hetero.txt"
total_time = 46.39            # seconds
total_data = 1288895          # bytes

pattern = re.compile(r"hadoop-worker[0-9]")
counts = Counter()

# === STEP 1: Extract task counts ===
with open(log_file, "r") as f:
    for line in f:
        if "Container:" in line:
            matches = pattern.findall(line)
            for m in matches:
                counts[m] += 1

total_tasks = sum(counts.values())

print("\n=== TASK DISTRIBUTION ===")
for node, count in counts.items():
    print(f"{node}: {count} tasks ({count/total_tasks:.2%})")

print(f"\nTotal tasks: {total_tasks}")

# === STEP 2: ANODE COMPUTATION ===
print("\n=== ANODE METRICS ===")

results = {}

for node, count in counts.items():
    time_node = (count / total_tasks) * total_time
    data_node = (count / total_tasks) * total_data

    ndt = time_node / data_node
    capacity = 1 / ndt if ndt != 0 else 0

    results[node] = {
        "tasks": count,
        "time": time_node,
        "data": data_node,
        "ndt": ndt,
        "capacity": capacity
    }

# === PRINT RESULTS ===
for node, r in results.items():
    print(f"\n{node}")
    print(f"  Tasks     : {r['tasks']}")
    print(f"  Time (s)  : {r['time']:.4f}")
    print(f"  Data (B)  : {r['data']:.2f}")
    print(f"  NDT       : {r['ndt']:.8f}")
    print(f"  Capacity  : {r['capacity']:.2f}")
