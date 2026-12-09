# ANODE & HR-Pro Benchmark Execution Guide

This guide ensures you can consistently reproduce the results for your thesis presentation. Since we resolved the Java thread synchronization and HDFS topology bugs, your environment is now strictly deterministic.

---

### Step 1: Format and Clean the Cluster (Important)
Before your demo, make sure no leftover stress processes or zombie tasks are skewing your baseline metrics.

**Command:**
```bash
/home/hadoop/cleanup.sh && pkill -9 -u hadoop yes
```
*(This ensures all nodes are cleanly reset and no "yes" processes are burning CPU in the background).*

---

### Step 2: Test 1 – Vanilla Hadoop vs Base ANODE
This test proves that ANODE correctly mitigates **Static Heterogeneity** (a predictable straggler) precisely as defined in Verma et al. (2025).

**Command:**
```bash
python3 /home/hadoop/demo_vanilla_vs_anode.py
```

**What to expect in the output:**
1. **Training Phase:** The script correctly pushes 2GB of data and maps the node capacities. Since `worker1` is globally capped at 50% CPU in VirtualBox, it will show a very high NDT (e.g., $1.72 \times 10^{-6}$).
2. **Vanilla Run:** Blocks are placed purely randomly. Expect a wall-clock time of **~110s - 120s**.
3. **ANODE Run:** The Java policy steps in and mathematically restricts blocks on `worker1` precisely to match its capacity. Expect a wall-clock time of **~95s - 100s**.
4. **Improvement:** The script prints both wall-clock times and the percentage difference. Save the full output as the record of the run.

---

### Step 3: Test 2 – Base ANODE vs ANODE HR-Pro 
This test introduces a **Dynamic Sabotage** on `worker3`, introducing a failure that ANODE's static history cannot predict. This is where your HR-Pro extension shines.

**Command:**
```bash
python3 /home/hadoop/demo_anode_vs_hrpro.py
```

**What to expect in the output:**
1. **Base ANODE Run:** Because the NDT history viewed `worker3` as healthy during training, ANODE gives it a full share of blocks. The script then dynamically injects stress into `worker3`. Base ANODE helplessly waits as `worker3` becomes a massive straggler. Expect a wall-clock time of **~150s+**.
2. **HR-Pro Run:** Your agent detects the CPU saturation *live*. It dynamically recalculates R-values, forces new blocks away from `worker3`, and simultaneously triggers YARN V-core scaling limits. Expect a much faster wall-clock time of **~90-100s**.
3. **Improvement:** The script prints both wall-clock times and the percentage difference. Save the full output as the record of the run.

> **Note on stress level:** The size of the improvement depends directly on how much stress is injected on `worker3` (the number of `yes` loops in `demo_anode_vs_hrpro.py`). Always report the stress level together with the result.
