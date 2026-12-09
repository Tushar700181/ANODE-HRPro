import random
print("Generating massive ML dataset for CPU stress test...")
with open("synthetic_control.data", "w") as f:
    for i in range(200000):
        # 60 columns of random floats
        row = " ".join([str(round(random.uniform(0, 100), 2)) for _ in range(60)])
        f.write(row + "\n")
        if i % 50000 == 0 and i > 0:
            print(f"{i} rows generated...")
print("Dataset complete! Size: ~75MB of pure math.")
