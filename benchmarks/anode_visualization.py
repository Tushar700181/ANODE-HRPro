import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
import os

# Define file paths
CSV_PATH = 'anode_results_NOISY_NEIGHBOR.csv'
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

def generate_report():
    if not os.path.exists(CSV_PATH):
        print(f"Error: {CSV_PATH} not found.")
        return

    # Load the CSV and take the last 3 rows (most recent Hero Run)
    df = pd.read_csv(CSV_PATH)
    final_results = df.tail(3).copy()

    # Ensure numeric types
    final_results['Baseline_s'] = pd.to_numeric(final_results['Baseline_s'])
    final_results['HR_Pro_s'] = pd.to_numeric(final_results['HR_Pro_s'])
    final_results['Gain_pct'] = pd.to_numeric(final_results['Gain_pct'])

    # Set professional academic styling (White Background)
    plt.style.use('seaborn-v0_8-muted') if 'seaborn-v0_8-muted' in plt.style.available else plt.style.use('ggplot')
    
    colors_base = '#d63031' # Academic Red
    colors_pro = '#0984e3'  # Academic Blue

    # --- CHART 1: Execution Time Comparison ---
    fig, ax = plt.subplots(figsize=(12, 7), facecolor='white')
    ax.set_facecolor('#f9f9f9')
    x = np.arange(len(final_results['Workload']))
    width = 0.35

    rects1 = ax.bar(x - width/2, final_results['Baseline_s'], width, label='Standard Hadoop (Baseline)', color=colors_base, edgecolor='black', linewidth=0.8)
    rects2 = ax.bar(x + width/2, final_results['HR_Pro_s'], width, label='ANODE HR-Pro (Optimized)', color=colors_pro, edgecolor='black', linewidth=0.8)

    ax.set_ylabel('Execution Time (Seconds)', fontsize=13, color='black')
    ax.set_title('Performance Comparison: Standard Hadoop vs. ANODE HR-Pro', fontsize=16, fontweight='bold', pad=25, color='black')
    ax.set_xticks(x)
    ax.set_xticklabels(final_results['Workload'].str.upper(), fontsize=12, fontweight='bold', color='black')
    ax.legend(fontsize=11, facecolor='white', edgecolor='black')
    ax.grid(axis='y', linestyle='--', alpha=0.7, color='gray')
    ax.tick_params(colors='black')

    # Add numeric labels on top of bars
    def autolabel(rects):
        for rect in rects:
            height = rect.get_height()
            ax.annotate(f'{height:.1f}s',
                        xy=(rect.get_x() + rect.get_width() / 2, height),
                        xytext=(0, 5),
                        textcoords="offset points",
                        ha='center', va='bottom', fontsize=10)

    autolabel(rects1)
    autolabel(rects2)

    plt.tight_layout()
    output1 = os.path.join(BASE_DIR, 'anode_execution_comparison.png')
    plt.savefig(output1, dpi=300)
    print(f"[✔] Generated: {output1}")

    # --- CHART 2: Percentage Gain ---
    plt.figure(figsize=(12, 6), facecolor='white')
    ax2 = plt.gca()
    ax2.set_facecolor('#fdfdfd')
    
    gain_vals = final_results['Gain_pct']
    # Professional blue bars for gains
    plt.barh(final_results['Workload'].str.upper(), gain_vals, color='#0fb9b1', edgecolor='black', alpha=0.8)
    
    plt.xlabel('Performance Gain (%)', fontsize=12, color='black')
    plt.title('ANODE HR-Pro: Performance Uplift Statistics', fontsize=16, fontweight='bold', pad=20, color='black')
    plt.grid(axis='x', linestyle='--', alpha=0.5, color='gray')
    plt.tick_params(colors='black')

    for i, v in enumerate(gain_vals):
        plt.text(v + 1, i, f'+{v:.2f}%', color='black', fontweight='bold', va='center', fontsize=12)

    plt.xlim(0, max(gain_vals) + 15)
    plt.tight_layout()
    output2 = os.path.join(BASE_DIR, 'anode_gain_summary.png')
    plt.savefig(output2, dpi=300)
    print(f"[✔] Generated: {output2}")

if __name__ == "__main__":
    generate_report()
