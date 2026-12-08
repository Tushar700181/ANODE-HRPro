# ANODE + HR-Pro: Smarter Data Placement for Heterogeneous Hadoop Clusters

[![CI](https://github.com/Tushar700181/ANODE-HRPro/actions/workflows/ci.yml/badge.svg)](https://github.com/Tushar700181/ANODE-HRPro/actions/workflows/ci.yml)
[![Hadoop cluster test](https://github.com/Tushar700181/ANODE-HRPro/actions/workflows/cluster-test.yml/badge.svg)](https://github.com/Tushar700181/ANODE-HRPro/actions/workflows/cluster-test.yml)
[![Live demo](https://img.shields.io/badge/live%20demo-open-00b894)](https://tushar700181.github.io/ANODE-HRPro/)

In a Hadoop cluster, **one slow machine slows down the whole job**: default HDFS spreads data blocks evenly, so the
weakest node gets as much work as the strongest and everyone waits for it.

This project **implements the ANODE paper** (Verma et al., IEEE Access 2025) inside Hadoop 3.4.1, and then
**extends it with HR-Pro**, our own proactive version that reacts to live machine load instead of only past logs.

| | |
|---|---|
| **Measured on a real cluster** | ANODE: **19% faster** than default Hadoop on average (up to 30% on K-Means). HR-Pro: a further **11% faster** than ANODE when a node is overloaded mid-run (up to 20% on WordCount). |
| **Built with** | Java (custom HDFS `BlockPlacementPolicy`), Python (monitoring agents, benchmarks), Hadoop 3.4.1 HDFS + YARN + MapReduce, HiBench workloads, Docker, GitHub Actions |
| **Try it** | [Interactive demo](https://tushar700181.github.io/ANODE-HRPro/) in the browser · Python simulator · Dockerised mini cluster |

[![Interactive demo](docs/images/demo.png)](https://tushar700181.github.io/ANODE-HRPro/)

---

## Contents

- [Results](#results)
- [How it works](#how-it-works)
- [Try it yourself](#try-it-yourself)
- [Lab setup](#lab-setup)
- [Repository layout](#repository-layout)
- [Paper and credits](#paper-and-credits)

## Results

All numbers are wall-clock job times measured on our 5-VM Hadoop cluster (details in [Lab setup](#lab-setup) and the
full [project report](docs/HR-Pro_report.pdf)).

### Test 1: Default Hadoop vs ANODE

Worker 1 is throttled to 50% CPU to create a straggler node.

![Test 1 chart](docs/images/test1_vanilla_vs_anode.png)

### Test 2: ANODE vs HR-Pro

Worker 1 is still throttled, **and** worker 3 is hit with a CPU-burning process *after* ANODE learned its history,
so ANODE still thinks worker 3 is healthy.

![Test 2 chart](docs/images/test2_anode_vs_hrpro.png)

| Benchmark | Type | Default (s) | ANODE (s) | Gain | ANODE (s) | HR-Pro (s) | Gain |
|---|---|--:|--:|--:|--:|--:|--:|
| WordCount | CPU | 55 | 39 | **29%** | 133 | 107 | **20%** |
| K-Means | CPU | 70 | 49 | **30%** | 33 | 27 | **18%** |
| Bayesian | CPU | 143 | 119 | 17% | 145 | 139 | 4% |
| Sort | I/O | 58 | 47 | 19% | 59 | 51 | 14% |
| TeraSort | I/O | 83 | 70 | 16% | 85 | 77 | 9% |
| Sleep | synthetic | 69 | 67 | 3% | 70 | 71 | -1% |
| **Average** | | | | **19%** | | | **11%** |

*Test 1 columns on the left, Test 2 on the right. Sleep does almost no data processing, so placement cannot help it;
it is kept as a control.*

**What stands out**

- **Workload awareness works.** In Test 2, worker 3's CPU is at 100%. For CPU-heavy WordCount its risk score is
  R = 0.83, so HR-Pro evicts it. For disk-heavy TeraSort the same node scores R = 0.16, so HR-Pro keeps using it.
  Same machine, opposite decision, both correct.
- **Eviction has to cover YARN too.** Removing a node from HDFS alone is not enough, because YARN can still schedule
  tasks there. Evicting it from both is where WordCount's 133 s → 107 s comes from.
- **Quotas fix small jobs.** Random weighted placement can pile a small file's blocks onto one node. Fixed per-node
  quotas removed that (Sort 59 s → 51 s).

## How it works

![Architecture](docs/images/architecture.svg)

**ANODE (the paper).** After each job, an agent reads the MapReduce job history and computes a *Normalised Duration
Time* for every node. That gives each node a capacity `Cᵢ`. Our custom HDFS placement policy then sends each new block
to a node chosen with probability `Cᵢ / ΣC`, so faster nodes store, and therefore process, more of the data.

**HR-Pro (our extension).** ANODE only knows the past. HR-Pro adds four things:

1. **Live telemetry.** Before each job, read CPU, memory and disk load from `/proc` on every worker and compute a
   risk score `R = α·CPU + β·memory + γ·disk`.
2. **Workload-aware weights.** CPU-bound jobs use `R = 0.8·CPU + 0.1·mem + 0.1·disk`. I/O-bound jobs use
   `R = 0.1·CPU + 0.1·mem + 0.8·disk`.
3. **Cross-layer eviction.** If `R > 0.30`, the node's HDFS weight is set to 0 *and* its YARN capacity is set to
   0 vCores, so neither data nor tasks go there.
4. **Deterministic block quotas.** Each node gets exactly `round(Cᵢ / ΣC × Btotal)` blocks, where
   `Btotal = ⌈file size / block size⌉`, instead of relying on random draws.

The Java side is in [`patches/java/PerformanceAwareBlockPlacementPolicy.java`](patches/java/PerformanceAwareBlockPlacementPolicy.java);
the agents are in [`agents/python/`](agents/python/).

## Try it yourself

Three ways, from 10 seconds to 10 minutes.

### 1. Interactive demo (nothing to install)

Open **https://tushar700181.github.io/ANODE-HRPro/**. Pick a scenario and a workload, press *Run one job*, and watch
where each policy puts the blocks. The *Custom* scenario lets you overload any node yourself.

The demo runs a simplified model of the cluster so the idea is easy to see. It is a teaching tool, not a benchmark;
the measured numbers are the ones above.

### 2. Python simulator (Python 3.9+, no packages needed)

The same model as the demo, from the command line:

```bash
python simulator/anode_sim.py --all --scenario test2
```

```text
Scenario test2: worker1 throttled to 50% CPU, worker3 CPU-stressed after history was recorded
  worker3: risk(cpu job)=0.83  risk(io job)=0.16
job          vanilla     anode     hrpro   anode vs vanilla  hrpro vs anode
kmeans         46.3s     47.2s     35.9s             -1.9%           23.9%
wordcount      61.2s     62.8s     47.4s             -2.7%           24.6%
...
```

Run the tests with `pip install pytest && pytest tests`.

### 3. Real Hadoop cluster in Docker

A lightweight version of the lab cluster: 1 master + 2 workers, with worker 1 limited to half a CPU. It builds Hadoop
3.4.1 with our placement policy compiled in. It needs Docker and about 4 GB of free RAM (on Windows, run the
commands in WSL or Git Bash).

```bash
./docker/get-hadoop.sh                                  # once, downloads Hadoop (~1 GB)
docker compose -f docker/docker-compose.yml up -d --build
./scripts/smoke_test.sh
```

The smoke test uploads the same 16-block file twice and counts where the blocks went, then runs a real WordCount job
(output trimmed):

```text
== 1) Default HDFS placement
  blocks per node: worker1=7 worker2=9
== 2) ANODE placement (worker1 capacity 0.25, worker2 capacity 1.0)
  blocks per node: worker1=3 worker2=13
  expected quota:  worker1=3 worker2=13
== 3) WordCount on YARN
  Job job_..._0002 completed successfully
  Launched map tasks=16, Data-local map tasks=15
== PASS
```

You don't need a big laptop to see this: the **Hadoop cluster test** workflow runs exactly these steps on GitHub's
free runners on every change. Open the latest run under the
[Actions tab](https://github.com/Tushar700181/ANODE-HRPro/actions/workflows/cluster-test.yml) to see the output.

Web UIs while the cluster is up: HDFS http://localhost:9870, YARN http://localhost:8088. Stop it with
`docker compose -f docker/docker-compose.yml down -v`.

The original 4-worker layout used for development is in [`docker/docker-compose.full.yml`](docker/docker-compose.full.yml).

## Lab setup

The measured results come from a VMware cluster in our college lab:

- 5 Ubuntu 20.04 VMs: 1 master (NameNode, ResourceManager, JobHistory Server) and 4 workers (DataNode + NodeManager)
- Hadoop 3.4.1, Java 11, HDFS replication 3
- Workloads from the HiBench suite: WordCount, Sort, TeraSort, K-Means, Bayesian, Sleep
- Straggler created by limiting worker 1 to 50% CPU (Test 1); in Test 2, worker 3 additionally runs a CPU stress process
- Each benchmark run under each policy, comparing wall-clock job time

Benchmark drivers are in [`benchmarks/`](benchmarks/) (for example `anode_vs_hrpro_benchmark.py` and
`demo_anode_vs_hrpro.py`), Hadoop configs in [`config/hadoop/`](config/hadoop/), and lab helper scripts in
[`scripts/lab/`](scripts/lab/).

## Repository layout

```text
patches/java/      Custom HDFS block placement policy + YARN agent (Java)
agents/python/     ANODE and HR-Pro monitoring / rebalancing agents
benchmarks/        Benchmark drivers, log parsers and chart scripts used in the lab
config/hadoop/     Hadoop configs and per-workload node weights from the lab cluster
docker/            Dockerfile and compose files for the mini and full clusters
simulator/         Dependency-free simulator of the three placement policies
demo/              Interactive web demo (GitHub Pages)
scripts/           Smoke test, result charts, lab helper scripts
tests/             Simulator tests
docs/              Project report (PDF), design notes, images; dev-notes/ holds working notes
```

## Paper and credits

- **Paper:** V. P. Verma, S. Kumar and N. S. Naik, "Adaptive Node-Oriented Data Placement for Heterogeneous Hadoop
  Clusters," *IEEE Access*, 2025. [doi:10.1109/ACCESS.2025.3565759](https://doi.org/10.1109/ACCESS.2025.3565759)
- **Implementation and HR-Pro extension:** Tushar Venkat Challa and M. A. Jawad Ali Khan, Big Data Systems project, 2026.
  Full write-up: [docs/HR-Pro_report.pdf](docs/HR-Pro_report.pdf).
