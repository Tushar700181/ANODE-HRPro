import os, shutil
# Clean old data
if os.path.exists('bayes_raw'): shutil.rmtree('bayes_raw')
os.makedirs('bayes_raw/science', exist_ok=True)
os.makedirs('bayes_raw/history', exist_ok=True)

print("Generating Hadoop-friendly Bayes data (fewer, larger files)...")
for i in range(100):
    # Science: 1000 lines per file
    with open(f'bayes_raw/science/sci_chunk_{i}.txt', 'w') as f:
        f.write("physics quantum gravity relativity space time " * 500 + "\n")
    # History: 1000 lines per file
    with open(f'bayes_raw/history/hist_chunk_{i}.txt', 'w') as f:
        f.write("caesar empire republic conquest rome legion " * 500 + "\n")
print("Done! Categories created in ~/bayes_raw/ (200 files total)")
