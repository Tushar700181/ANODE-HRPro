import matplotlib.pyplot as plt
import numpy as np

# Balanced lists: 5 labels, 5 data points each
workloads = ['WordCount', 'Sort', 'K-Means', 'Bayes', 'TeraSort']
baseline = [107.7, 60.32, 85.33, 89.2, 74.71]  # Added TeraSort Baseline
anode = [83.68, 49.77, 70.7, 85.18, 72.1]      # Added TeraSort ANODE

x = np.arange(len(workloads))
width = 0.35

fig, ax = plt.subplots(figsize=(10, 6))
rects1 = ax.bar(x - width/2, baseline, width, label='Baseline', color='gray')
rects2 = ax.bar(x + width/2, anode, width, label='ANODE', color='skyblue')

ax.set_ylabel('Execution Time (seconds)')
ax.set_title('ANODE Performance Evaluation (Verma et al. 2025)')
ax.set_xticks(x)
ax.set_xticklabels(workloads)
ax.legend()

# Optional: Add percentage improvement labels on top
for i in range(len(workloads)):
    improvement = ((baseline[i] - anode[i]) / baseline[i]) * 100
    ax.text(x[i], max(baseline[i], anode[i]) + 2, f'{improvement:.1f}%', ha='center', fontweight='bold')

plt.tight_layout()
plt.savefig('results_graph.png')
print("Graph saved successfully as results_graph.png")
