import pandas as pd
import matplotlib.pyplot as plt
import numpy as np

file_path = 'anode_final_report.csv'

# 1. Load and clean the data
# We handle the header and potential duplicate kmeans entries
df = pd.read_csv(file_path, names=['Workload', 'Baseline_Sec', 'ANODE_Sec', 'Improvement_Percent'])
# Remove the 7-second kmeans error run
df = df[df['Baseline_Sec'] > 10].copy()

# 2. Professional Label Mapping
name_mapping = {
    'pi': 'Pi Calculation\n(Max Compute)',
    'wordcount': 'WordCount\n(Standard ETL)',
    'kmeans': 'K-Means\n(Iterative ML)',
    'grep': 'Distributed Grep\n(Regex Parsing)',
    'bayes': 'Naive Bayes\n(ML Pipeline)',
    'wordstddev': 'WordStdDev\n(I/O Stress)',
    'terasort': 'TeraSort\n(Max I/O)'
}
df['Display_Name'] = df['Workload'].map(name_mapping).fillna(df['Workload'])

# 3. Sort by performance gain (The Gradient)
df = df.sort_values('Improvement_Percent', ascending=False)

# 4. Initialize Plot
#plt.style.use('seaborn-v0_8-muted')
plt.style.use('ggplot')
fig, ax = plt.subplots(figsize=(12, 7))
x = np.arange(len(df['Display_Name']))
width = 0.35

# 5. Plot Bars
rects1 = ax.bar(x - width/2, df['Baseline_Sec'], width, label='Baseline (Default Hadoop)', color='#A9A9A9', edgecolor='black', alpha=0.8)
rects2 = ax.bar(x + width/2, df['ANODE_Sec'], width, label='ANODE (Our Framework)', color='#2E8B57', edgecolor='black')

# 6. Aesthetic Touches
ax.set_ylabel('Execution Time (Seconds)', fontsize=12, fontweight='bold')
ax.set_title('ANODE Performance Spectrum: From Compute-Bound to I/O-Bound\n(Shared-Storage Virtualized Environment)', fontsize=15, fontweight='bold', pad=25)
ax.set_xticks(x)
ax.set_xticklabels(df['Display_Name'], fontsize=10, fontweight='bold', rotation=0)
ax.legend(loc='upper right', fontsize=11)
ax.grid(axis='y', linestyle='--', alpha=0.5)

# 7. Add Percentage Labels with Color Logic
for i in range(len(x)):
    gain = df['Improvement_Percent'].iloc[i]
    y_val = df['ANODE_Sec'].iloc[i]
    
    # Logic: Green for win, Red for loss
    color = '#006400' if gain > 0 else '#8B0000'
    text = f'+{gain}%' if gain > 0 else f'{gain}%'
    
    ax.annotate(text,
                xy=(x[i] + width/2, y_val),
                xytext=(0, 7), 
                textcoords="offset points",
                ha='center', va='bottom',
                fontsize=11, fontweight='bold', color=color)

# Add a "Bottleneck Zone" annotation
ax.annotate('The "I/O Wall"\n(Shared SSD Bottleneck)', xy=(5.5, df['ANODE_Sec'].max()*0.2), 
            xytext=(4.5, df['ANODE_Sec'].max()*0.4),
            arrowprops=dict(facecolor='black', shrink=0.05, width=1, headwidth=8),
            fontsize=12, fontweight='bold', color='#8B0000', ha='center')

plt.tight_layout()
plt.savefig('ANODE_Final_Results.png', dpi=300)
print("\n[SUCCESS] Final thesis chart saved as 'ANODE_Final_Results.png'")
