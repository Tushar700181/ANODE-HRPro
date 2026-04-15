import matplotlib.pyplot as plt
import os
import numpy as np

# Apply a professional style
try:
    plt.style.use('seaborn-v0_8-whitegrid')
except:
    plt.style.use('ggplot')

# Data for Test 1
labels1 = ['Default Hadoop\n(Random Placement)', 'Base ANODE\n(Data Locality)']
times1 = [253.72, 205.56]
colors1 = ['#FF6B6B', '#4ECDC4']

fig, ax = plt.subplots(figsize=(8, 6))
bars = ax.bar(labels1, times1, color=colors1, width=0.5, edgecolor='black', linewidth=1.5)

# Add values on top of bars
for bar in bars:
    height = bar.get_height()
    ax.text(bar.get_x() + bar.get_width()/2., height + 3,
            f'{height:.1f}s', ha='center', va='bottom', fontweight='bold', fontsize=12)

ax.set_ylabel('Wall-Clock Execution Time (seconds)', fontsize=12, fontweight='bold')
ax.set_title('Test 1: Static Heterogeneity Mitigation\n(Worker 1 at 50% CPU)', fontsize=14, fontweight='bold', pad=15)
ax.set_ylim(0, 300)

# Add improvement annotation
plt.annotate('19.0% Improvement', 
             xy=(1, 205.56), xytext=(0.5, 230),
             arrowprops=dict(facecolor='black', shrink=0.05, width=1.5, headwidth=8),
             fontsize=12, fontweight='bold', ha='center', bbox=dict(boxstyle="round,pad=0.3", fc="yellow", alpha=0.3))

plt.tight_layout()
plt.savefig('/tmp/anode_test1.png', dpi=300, bbox_inches='tight')
plt.close()

# Data for Test 2
labels2 = ['Base ANODE\n(Blind to Live Stress)', 'ANODE HR-Pro\n(Live Telemetry & Evasion)']
times2 = [624.98, 135.46]
colors2 = ['#FF6B6B', '#4ECDC4']

fig, ax = plt.subplots(figsize=(8, 6))
bars = ax.bar(labels2, times2, color=colors2, width=0.5, edgecolor='black', linewidth=1.5)

for bar in bars:
    height = bar.get_height()
    ax.text(bar.get_x() + bar.get_width()/2., height + 10,
            f'{height:.1f}s', ha='center', va='bottom', fontweight='bold', fontsize=12)

ax.set_ylabel('Wall-Clock Execution Time (seconds)', fontsize=12, fontweight='bold')
ax.set_title('Test 2: Dynamic Sabotage Mitigation\n(Worker 3 Intensely Stressed Live)', fontsize=14, fontweight='bold', pad=15)
ax.set_ylim(0, 700)

plt.annotate('78.3% Improvement', 
             xy=(1, 135.46), xytext=(0.5, 400),
             arrowprops=dict(facecolor='black', shrink=0.05, width=1.5, headwidth=8),
             fontsize=12, fontweight='bold', ha='center', bbox=dict(boxstyle="round,pad=0.3", fc="yellow", alpha=0.3))

plt.tight_layout()
plt.savefig('/tmp/anode_test2.png', dpi=300, bbox_inches='tight')
plt.close()

print("Plots successfully generated in /tmp/")
