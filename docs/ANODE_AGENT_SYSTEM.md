# ANODE Two-Part Agent System

## Overview

The ANODE agent system is a **hybrid Java/Python feedback loop** that implements the adaptive block placement strategy described in the Verma et al. (2025) paper.

### Architecture

The system has **two complementary components**:

#### 1. **Python Component (The "Brain")**
- **Location:** `agents/python/anode_base_agent.py`
- **Role:** Analyzes job history and computes node capacities
- **Process:**
  1. Runs AFTER a workload completes
  2. Parses Hadoop History Server logs (via REST API)
  3. Extracts task execution times (Texec) and bytes read (W(t))
  4. Computes Normalized Duration Time (NDT) for each task
  5. Calculates average NDT and Processing Capacity (Ci = 1/avg_NDT) for each node
  6. Writes capacity weights to `/tmp/anode_capacities/{workload}.xml`
- **Output Format:** 
  ```
  hadoop-worker1:0.60,hadoop-worker2:1.0,hadoop-worker3:1.0,hadoop-worker4:1.5
  32
  ```
  Line 1: Normalized capacity weights (comma-separated hostname:weight pairs)
  Line 2: Total blocks (Btotal) in the cluster

#### 2. **Java Component (The "Trigger")**
- **Location:** `patches/java/ANODE*.java`
- **Role:** Integrates into ResourceManager and applies learned capacities
- **Components:**
  - `ANODEResourceManagerAgent.java` - Main agent logic
  - `ANODEEventHandler.java` - Event listener
  - `ANODEInitializerService.java` - Initialization/registration
- **Process:**
  1. Registers with ResourceManager's event dispatcher
  2. Intercepts job submission events (APP_SUBMITTED)
  3. Extracts workload name from job configuration
  4. Checks for `/tmp/anode_capacities/{workload}.xml`
  5. If found, parses capacity weights
  6. Updates `hdfs-site.xml` with learned weights
  7. Triggers dynamic reconfiguration via `dfsadmin -reconfig namenode`
- **Key Methods:**
  - `onApplicationSubmitted()` - Entry point when job submitted
  - `parseCapacityWeights()` - Parses XML to extract weights
  - `updateHdfsConfiguration()` - Writes weights to config
  - `triggerNameNodeReconfig()` - Applies changes dynamically

### The Feedback Loop

```
Job Execution Flow:
┌─────────────────────────────────────────────────────────────────┐
│ 1. Initial Run (Workload = "wordcount")                         │
│    ┌─ Job submitted                                             │
│    ├─ Java agent checks for wordcount.xml (not found yet)      │
│    ├─ Job runs with default balanced block placement           │
│    └─ Generates job history logs in JobHistory Server          │
└─────────────────────────────────────────────────────────────────┘
         ↓
┌─────────────────────────────────────────────────────────────────┐
│ 2. Analysis Phase                                               │
│    ┌─ Python agent triggered (after job completes)             │
│    ├─ Parses job history logs                                  │
│    ├─ Computes NDT for each node                               │
│    ├─ Calculates Ci and normalized weights                     │
│    └─ Writes wordcount.xml to /tmp/anode_capacities/           │
└─────────────────────────────────────────────────────────────────┘
         ↓
┌─────────────────────────────────────────────────────────────────┐
│ 3. Optimization Run (Second execution of "wordcount")           │
│    ┌─ Job submitted                                             │
│    ├─ Java agent finds wordcount.xml                           │
│    ├─ Parses weights: W1=0.6, W2=1.0, W3=1.0, W4=1.5          │
│    ├─ Updates hdfs-site.xml with weights                       │
│    ├─ Calls dfsadmin -reconfig (no restart needed)            │
│    ├─ Job runs with OPTIMIZED block placement                 │
│    │  (fewer blocks → slower nodes, more → faster nodes)      │
│    └─ Expected to be faster on a heterogeneous cluster        │
└─────────────────────────────────────────────────────────────────┘
```

## Paper Equations Implemented

### Python Component (anode_base_agent.py)
- **Eq.1:** `NDT_i(t) = T_exec(t) / W(t)` - Normalized Duration Time
- **Eq.2:** `avg_NDT_i = (1/|T_i|) * Σ NDT_i(t)` - Average NDT per node
- **Eq.3:** `C_i = 1 / avg_NDT_i` - Processing Capacity

### Java Component (PerformanceAwareBlockPlacementPolicy.java)
- **Eq.4:** `BA_i = (C_i / Σ C_j) * B_total` - Block Assignment quota
- **Eq.5:** `P_i = C_i / Σ C_j` - Probabilistic sampling weight
- **Eq.6:** `LV = variance(BA_i / C_i)` - Load variance (monitoring metric)

## Implementation Details

### Python Agent Output Format

After analyzing job history, the Python agent creates:
```
/tmp/anode_capacities/{workload}.xml

Example content:
hadoop-worker1:0.60,hadoop-worker2:1.0,hadoop-worker3:1.0,hadoop-worker4:1.5
32
```

### Java Agent Configuration

To enable the Java agent, add to `yarn-site.xml`:
```xml
<property>
  <name>anode.agent.enabled</name>
  <value>true</value>
</property>
```

### HDFS Configuration Update

The Java agent updates `hdfs-site.xml` with capacity weights:
```xml
<property>
  <name>dfs.datanode.data.dir.weight.hadoop-worker1</name>
  <value>0.60</value>
</property>
<property>
  <name>dfs.datanode.data.dir.weight.hadoop-worker4</name>
  <value>1.5</value>
</property>
```

### Dynamic Reconfiguration

Instead of restarting, the agent calls:
```bash
/opt/hadoop/bin/hdfs dfsadmin -reconfig namenode start
```

This applies the new weights to the NameNode without cluster downtime.

## Workflow Example: WordCount Benchmark

### Step 1: First Run (Learning Phase)
```bash
# Submit WordCount job with default settings
hadoop jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar \
  wordcount /input /output1

# Generates: /user/hadoop/jobhistory/done/.../*.xml
```

### Step 2: Python Analysis
```bash
python3 agents/python/anode_base_agent.py wordcount wordcount

# Parses job history
# Computes NDT per node
# Writes: /tmp/anode_capacities/wordcount.xml
```

### Step 3: Second Run (Optimization Phase)
```bash
# Clear previous output
rm -rf /output1

# Submit same job again
hadoop jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar \
  wordcount /input /output1

# Java agent detects wordcount.xml
# Updates hdfs-site.xml
# Triggers dfsadmin -reconfig
# Job runs with optimized placement
```

### Expected Results

For a heterogeneous cluster:
- **Worker-1 (0.3 CPU, 1G RAM):** Slower → gets fewer blocks
- **Worker-4 (1.2 CPU, 6G RAM):** Faster → gets more blocks
- **Second run:** expected to be faster on a heterogeneous cluster (measured results: see the README)

## Key Design Decisions

### 1. Capacity File Location
- **Why `/tmp/anode_capacities/`?**
  - Local filesystem for fast access
  - Java agent can read immediately without HDFS overhead
  - Easy to clean between test runs
  - Visible for debugging

### 2. Java/Python Split
- **Why not pure Python?**
  - ResourceManager is Java-based; hooking from inside is more efficient
  - Java agent gets job metadata directly from ResourceManager
  - Can call dfsadmin without shell subprocess overhead
  
- **Why not pure Java?**
  - Job history parsing is complex; Python is more suitable
  - Easier to test Python component independently
  - Can swap Python component without recompiling Java

### 3. Event Interception Point
- **Why APP_SUBMITTED and not APP_STARTED?**
  - Intercepts earliest, before resource allocation
  - Gives NameNode time to apply weights before mappers start
  - Can fail gracefully without killing the job

### 4. Dynamic Reconfiguration
- **Why `dfsadmin -reconfig` instead of restarting?**
  - Paper requirement: no cluster restart
  - `dfsadmin -reconfig` applies changes online
  - Blocks already placed won't move (fine for learning phase)
  - Next file created will use new weights

## Testing the System

### Prerequisites
1. Docker cluster running with heterogeneous resources
2. Job History Server enabled (mapred-site.xml configured)
3. Java classes compiled and in Hadoop CLASSPATH
4. `/tmp/anode_capacities/` directory writable on master node

### Test Workflow
```bash
# 1. Clear previous data
docker exec hadoop-master rm -rf /tmp/anode_capacities/*.xml
docker exec hadoop-master hadoop fs -rm -r /output

# 2. Run job 1 (learning)
docker exec hadoop-master hadoop jar ... wordcount /input /output

# 3. Trigger Python analysis
docker exec hadoop-master python3 agents/python/anode_base_agent.py wordcount wordcount

# 4. Verify capacity file created
docker exec hadoop-master ls -la /tmp/anode_capacities/

# 5. Clear output
docker exec hadoop-master hadoop fs -rm -r /output

# 6. Run job 2 (optimization)
# Java agent will automatically apply capacities
docker exec hadoop-master hadoop jar ... wordcount /input /output

# 7. Compare execution times
# Compare Job 2 with Job 1 (measured results: see the README)
```

## Troubleshooting

### Problem: Python agent finds empty job history
**Solution:** 
- Verify Job History Server is running: `jps | grep JobHistoryServer`
- Check mapred-site.xml has `mapreduce.jobhistory.address` configured
- Ensure jobs are completing successfully (check task logs)

### Problem: Java agent doesn't detect capacity file
**Solution:**
- Check `/tmp/anode_capacities/` exists and is readable by Hadoop user
- Verify file format: first line should be `hostname:weight,hostname:weight,...`
- Check ResourceManager logs for "Found capacity file" message

### Problem: dfsadmin -reconfig fails
**Solution:**
- Verify NameNode is running and responsive
- Check if user has permission to run `dfsadmin -reconfig`
- Manually test: `hdfs dfsadmin -reconfig namenode start`

## Future Enhancements

1. **Persistence:** Store discovered capacities in HDFS for reuse across restarts
2. **Prediction:** Use machine learning to predict next workload type
3. **Automatic Triggering:** Integrate Python analysis directly into job completion workflow
4. **Multi-Workload:** Track capacities per workload type (wordcount vs sort vs kmeans)
5. **Load Balancing:** Combine with YARN's capacity scheduler for YARN-level fairness

## References

- ANODE Paper: "Adaptive Node-Oriented Data Placement for Heterogeneous Hadoop Clusters"
- Verma et al., 2025
- Original Paper Equations (1-6) fully implemented
