import random
with open("kmeans_raw.csv", "w") as f:
    for i in range(100000):
        # Create 10 random dimensions
        points = [str(random.uniform(0, 100)) for _ in range(10)]
        f.write(",".join(points) + "\n")
