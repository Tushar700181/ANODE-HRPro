import subprocess, time, sys, os

# --- PATHS ---
EXAMPLES_JAR = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
MAHOUT_JAR = os.path.expanduser("~/mahout-examples.jar")
INPUT_FILE = "/user/hadoop/single_big_input.txt"
ML_DATA_DIR = "/user/hadoop/mahout_data"

WORKLOADS = {
    "wordcount": "wordcount",
    "sort": "sort",
    "terasort": "terasort -Dmapreduce.job.reduces=1",
    "sleep": "sleep 10",
    "kmeans": "org.apache.mahout.clustering.kmeans.KMeansDriver",
    "bayes": "org.apache.mahout.classifier.naivebayes.test.TestNaiveBayesDriver"
}

def run_cmd(cmd):
    return subprocess.run(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def prepare_ml_data():
    """Convert raw text into Mahout Vectors (Required for Real ML)"""
    print("[0/7] PREP: Vectorizing data for Bayes/K-Means...")
    # Check if already exists
    if run_cmd(f"hdfs dfs -test -d {ML_DATA_DIR}/vecs").returncode == 0:
        print("    -> Data already vectorized. Skipping prep.")
        return

    # 1. Text to SequenceFiles
    run_cmd(f"hadoop jar {MAHOUT_JAR} org.apache.mahout.text.SequenceFilesFromDirectory -i {INPUT_FILE} -o {ML_DATA_DIR}/seq -ow")
    # 2. SequenceFiles to Sparse Vectors (TF-IDF)
    run_cmd(f"hadoop jar {MAHOUT_JAR} org.apache.mahout.vectorizer.SparseVectorsFromSequenceFiles -i {ML_DATA_DIR}/seq -o {ML_DATA_DIR}/vecs -nv -ow")
    print("    -> ML Data Ready.")

def run_hadoop_job(test_name, run_label):
    output_path = f"/user/hadoop/output_{test_name}_{run_label}_{int(time.time())}"
    
    # Check if we use Mahout or Standard Examples
    if test_name in ["kmeans", "bayes"]:
        if test_name == "kmeans":
            # Real K-Means clustering (using vectors created in prep)
            cmd = (f"hadoop jar {MAHOUT_JAR} {WORKLOADS[test_name]} "
                   f"-i {ML_DATA_DIR}/vecs/tfidf-vectors -c {ML_DATA_DIR}/clusters "
                   f"-o {output_path} -x 1 -cl -ow")
        else:
            # Real Naive Bayes Testing (using tfidf vectors)
            cmd = (f"hadoop jar {MAHOUT_JAR} {WORKLOADS[test_name]} "
                   f"-i {ML_DATA_DIR}/vecs/tfidf-vectors -m {ML_DATA_DIR}/model "
                   f"-o {output_path} -ow")
    else:
        # Standard WordCount/Sort/TeraSort
        cmd = (f"hadoop jar {EXAMPLES_JAR} {WORKLOADS[test_name]} "
               f"-Dmapreduce.input.fileinputformat.split.minsize=153092096 "
               f"{INPUT_FILE} {output_path}")

    print(f"[*] Executing {run_label.upper()} Job...")
    start = time.time()
    subprocess.run(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return round(time.time() - start, 2)

def deep_clean(test_name):
    print(f"[1/7] CLEAN: Removing old {test_name} outputs...")
    subprocess.run(f"hdfs dfs -rm -r /user/hadoop/output_{test_name}_*", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def reset_weights(test_name):
    print(f"[2/7] RESET: Setting {test_name}.xml to baseline (1.0)...")
    xml_path = os.path.expanduser(f"~/{test_name}.xml")
    with open(xml_path, "w") as f:
        f.write("hadoop-worker1:1.0,hadoop-worker2:1.0,hadoop-worker3:1.0")
    subprocess.run(f"python3 ~/anode_agent.py {test_name}", shell=True, stdout=subprocess.DEVNULL)

def run_kmeans_experiment():
    print("\n" + "="*65 + "\n REAL ML EVALUATION: K-MEANS (5 ITERATIONS) \n" + "="*65)
    prepare_ml_data()
    deep_clean("kmeans")
    reset_weights("kmeans")
    
    history = []
    for i in range(1, 6):
        print(f"[*] Iteration {i}/5...")
        duration = run_hadoop_job("kmeans", f"iter_{i}")
        history.append(duration)
        print(f"    -> Time: {duration}s")
        # Learning step
        subprocess.run(f"python3 ~/generate_capacities.py kmeans", shell=True, stdout=subprocess.DEVNULL)
        subprocess.run(f"python3 ~/anode_agent.py kmeans", shell=True, stdout=subprocess.DEVNULL)

    print("\n" + "="*65 + "\n K-MEANS LEARNING CURVE \n" + "="*65)
    baseline = history[0]
    for idx, t in enumerate(history):
        imp = ((baseline - t) / baseline) * 100 if idx > 0 else 0
        print(f" Pass {idx+1}: {t}s | Net Improvement: {imp:.2f}%")

def run_suite(test_name):
    if test_name == "kmeans":
        run_kmeans_experiment()
        return

    print("\n" + "="*65 + f"\n ANODE ISOLATED EVALUATION: {test_name.upper()} \n" + "="*65)
    if test_name == "bayes":
        prepare_ml_data()
        
    deep_clean(test_name)
    reset_weights(test_name)
    
    t_baseline = run_hadoop_job(test_name, "baseline")
    
    print(f"[4/7] LEARNING: Profiling {test_name} logs...")
    subprocess.run(f"python3 ~/generate_capacities.py {test_name}", shell=True, stdout=subprocess.DEVNULL)
    
    print(f"[5/7] APPLYING: Syncing weights for {test_name}...")
    subprocess.run(f"python3 ~/anode_agent.py {test_name}", shell=True, stdout=subprocess.DEVNULL)
    
    t_anode = run_hadoop_job(test_name, "anode")
    
    improvement = ((t_baseline - t_anode) / t_baseline) * 100
    print("\n" + "="*65)
    print(f" RESULTS: {test_name.upper()} | Improvement: {improvement:.2f}%")
    print("="*65 + "\n")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python3 anode_research_suite.py [wordcount|sort|terasort|sleep|kmeans|bayes]")
    else:
        run_suite(sys.argv[1].lower())



"""
import subprocess, time, sys, os

# --- PATHS ---
JAR_PATH = "/usr/local/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
INPUT_FILE = "/user/hadoop/single_big_input.txt"


WORKLOADS = {
    "wordcount": "wordcount",
    "sort": "sort",
    "terasort": "terasort -Dmapreduce.job.reduces=1",
    "sleep": "sleep 10",
    "kmeans": "wordcount" # We use WordCount to simulate the 'Work' of a K-Means pass
}

def deep_clean(test_name):
    subprocess.run(f"hdfs dfs -rm -r /user/hadoop/output_{test_name}_*", shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def reset_weights(test_name):
    xml_path = os.path.expanduser(f"~/{test_name}.xml")
    with open(xml_path, "w") as f:
        f.write("hadoop-worker1:1.0,hadoop-worker2:1.0,hadoop-worker3:1.0")
    subprocess.run(f"python3 ~/anode_agent.py {test_name}", shell=True, stdout=subprocess.DEVNULL)

def run_hadoop_job(test_name, run_label):
    output_path = f"/user/hadoop/output_{test_name}_{run_label}_{int(time.time())}"
    cmd = (
        f"hadoop jar {JAR_PATH} {WORKLOADS[test_name]} "
        f"-Dmapreduce.input.fileinputformat.split.minsize=153092096 "
        f"{INPUT_FILE} {output_path}"
    )
    start = time.time()
    subprocess.run(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return round(time.time() - start, 2)

def run_kmeans_experiment():
    test_name = "kmeans"
    iterations = 5
    history = []

    print("\n" + "="*65 + "\n ANODE ITERATIVE ML EVALUATION: K-MEANS (5 PASSES) \n" + "="*65)
    
    deep_clean(test_name)
    reset_weights(test_name)

    for i in range(1, iterations + 1):
        label = f"iter_{i}"
        print(f"[*] Starting Iteration {i}/{iterations}...")
        
        # 1. Run the Workload
        duration = run_hadoop_job(test_name, label)
        history.append(duration)
        print(f"    -> Time: {duration}s")

        # 2. ANODE Learning (Immediately update after each pass)
        subprocess.run(f"python3 ~/generate_capacities.py {test_name}", shell=True, stdout=subprocess.DEVNULL)
        subprocess.run(f"python3 ~/anode_agent.py {test_name}", shell=True, stdout=subprocess.DEVNULL)

    # Summary Table
    print("\n" + "="*65 + "\n K-MEANS LEARNING CURVE \n" + "="*65)
    baseline = history[0]
    for idx, t in enumerate(history):
        imp = ((baseline - t) / baseline) * 100 if idx > 0 else 0
        print(f" Iteration {idx+1}: {t}s | Improvement vs Start: {imp:.2f}%")
    print("="*65 + "\n")

def run_suite(test_name):
    if test_name == "kmeans":
        run_kmeans_experiment()
        return

    # ... [Keep your existing run_suite code here for wordcount/sort/etc] ...
    # (Just make sure the 'kmeans' check is at the top of the function)
    print("\n" + "="*65 + f"\n ANODE ISOLATED EVALUATION: {test_name.upper()} \n" + "="*65)
    deep_clean(test_name)
    reset_weights(test_name)
    t_baseline = run_hadoop_job(test_name, "baseline")
    subprocess.run(f"python3 ~/generate_capacities.py {test_name}", shell=True, stdout=subprocess.DEVNULL)
    subprocess.run(f"python3 ~/anode_agent.py {test_name}", shell=True, stdout=subprocess.DEVNULL)
    t_anode = run_hadoop_job(test_name, "anode")
    improvement = ((t_baseline - t_anode) / t_baseline) * 100
    print(f"\n RESULTS: {test_name.upper()} | Improvement: {improvement:.2f}%\n")

if __name__ == "__main__":
    run_suite(sys.argv[1].lower())

"""
