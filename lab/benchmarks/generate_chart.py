import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
import os

file_path = 'anode_final_report.csv'

# 1. Safely Load the Data
with open(file_path, 'r') as f:
    first_line = f.readline()
if 'Workload' in first_line:
    df = pd.read_csv(file_path)
else:
    df = pd.read_csv(file_path, names=['Workload', 'Baseline_Sec', 'ANODE_Sec', 'Improvement_Percent'])

# 2. Clean the Data (Drop the 7-second K-Means error run)
df = df[df['Baseline_Sec'] > 10].copy()

# 3. Format the Labels for the Thesis
name_mapping = {
    'pi': 'Pi Estimation\n(Pure CPU)',
    'wordcount': 'WordCount\n(Mixed I/O & CPU)',
    'kmeans': 'K-Means\n(Low Parallelism)',
    'terasort': 'TeraSort\n(Pure I/O)'
}
df['Display_Name'] = df['Workload'].map(name_mapping).fillna(df['Workload'])

# Sort from best performance gain to lowest
df = df.sort_values('Improvement_Percent', ascending=False)

# 4. Build the Professional Chart
x = np.arange(len(df['Display_Name']))
width = 0.35

fig, ax = plt.subplots(figsize=(10, 6))

# Plot bars
rects1 = ax.bar(x - width/2, df['Baseline_Sec'], width, label='Baseline (Default Hadoop)', color='#B0C4DE', edgecolor='black', linewidth=0.5)
rects2 = ax.bar(x + width/2, df['ANODE_Sec'], width, label='ANODE (Performance-Aware)', color='#3CB371', edgecolor='black', linewidth=0.5)

# Formatting
ax.set_ylabel('Execution Time (Seconds)', fontsize=12, fontweight='bold')
ax.set_title('ANODE Framework Performance vs. Default Hadoop\n(Single-Node Virtualized Environment)', fontsize=14, fontweight='bold', pad=20)
ax.set_xticks(x)
ax.set_xticklabels(df['Display_Name'], fontsize=11, fontweight='bold')
ax.legend(fontsize=11)
ax.grid(axis='y', linestyle='--', alpha=0.7)

# 5. Add Percentage Annotations
for i in range(len(x)):
    improvement = df['Improvement_Percent'].iloc[i]
    anode_val = df['ANODE_Sec'].iloc[i]
    
    color = '#006400' if improvement > 0 else '#8B0000'
    sign = '+' if improvement > 0 else ''
    
    ax.annotate(f'{sign}{improvement}%',
                xy=(x[i] + width/2, anode_val),
                xytext=(0, 5),
                textcoords="offset points",
                ha='center', va='bottom',
                color=color, fontweight='bold', fontsize=12)

# Save the high-resolution image
fig.tight_layout()
plt.savefig('anode_thesis_chart.png', dpi=300)
print("\n[SUCCESS] High-resolution chart saved as 'anode_thesis_chart.png'")
