with open("kmeans_raw.csv", "r") as f_in:
    with open("kmeans_raw.arff", "w") as f_out:
        f_out.write("@RELATION kmeans_data\n")
        for i in range(10):
            f_out.write(f"@ATTRIBUTE dim_{i} NUMERIC\n")
        f_out.write("@DATA\n")
        f_out.write(f_in.read())
