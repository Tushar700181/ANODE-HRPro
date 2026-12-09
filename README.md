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
| **What it does** | Replaces HDFS's default block placement with a capacity-weighted policy (ANODE), then adds live load checks, YARN eviction and fixed block quotas (HR-Pro) |
| **Verified** | The placement policy runs inside real Hadoop 3.4.1 and is tested on every change by a Docker cluster test on GitHub Actions |
| **Benchmarked** | 124 real Hadoop jobs on GitHub Actions with all logs published. Honest result: no speed-up on a single-host testbed (see [Results](#results)) |
| **Built with** | Java (custom HDFS `BlockPlacementPolicy`), Python (monitoring agents, benchmark drivers), Hadoop 3.4.1 HDFS + YARN + MapReduce, Apache Mahout, Docker, GitHub Actions |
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

### Verified: placement in real HDFS

The [Hadoop cluster test](https://github.com/Tushar700181/ANODE-HRPro/actions/workflows/cluster-test.yml) builds
Hadoop 3.4.1 with our policy, uploads the same 16-block file twice and counts where each block landed:

| Policy | Slow worker (capacity 0.25) | Fast worker (capacity 1.0) |
|---|--:|--:|
| Default HDFS | random (e.g. 7) | random (e.g. 9) |
| ANODE quota | **3** (= round(0.25 / 1.25 × 16)) | **13** |

The ANODE split is exact on every run, and a MapReduce WordCount job then runs on that data. See
[Try it yourself](#try-it-yourself) to run it on your own machine.

### Benchmark: job times (reproducible)

We benchmark every policy on a Docker cluster that runs on a free GitHub-hosted machine (4 cores, 16 GB):
1 master + 3 workers, each pinned to its own CPU core. Worker 1 gets half a core (the slow node). In the
*overload* scenario, worker 3 also runs two CPU-burning processes that start **after** ANODE learned its history.
Each job runs 4 times per policy, in rotating order. The workflow is
[`benchmark.yml`](.github/workflows/benchmark.yml) and the driver is
[`scripts/bench/run_bench.py`](scripts/bench/run_bench.py). Every command and its output are saved.

**Latest run** ([run 2](results/run-2/), [GitHub Actions log](https://github.com/Tushar700181/ANODE-HRPro/actions/runs/48329816575)),
mean job time in seconds, lower is better:

| Scenario | Job | Default HDFS | ANODE | HR-Pro v1 | HR-Pro v2 |
|---|---|--:|--:|--:|--:|
| Slow node | WordCount | 63.0 ± 8.5 | 60.6 ± 3.0 | 67.3 ± 12.3 | 71.5 ± 1.5 |
| Slow node | TeraSort | 45.2 ± 1.3 | 46.4 ± 1.3 | 45.8 ± 0.4 | 43.5 ± 1.9 |
| Slow node + overload | WordCount | 70.5 ± 4.8 | 69.7 ± 5.3 | 101.8 ± 4.1 | 93.2 ± 15.3 |
| Slow node + overload | TeraSort | 53.3 ± 4.1 | 51.2 ± 4.0 | 53.0 ± 1.6 | 54.1 ± 7.7 |

[Run 1](results/run-1/) (5 repeats, without v2) gave the same picture.

**What we found**

- **The mechanisms work.** ANODE measured the throttled worker at 34–44% of the speed of the others and gave it
  fewer blocks, exactly matching the quotas. HR-Pro's live check flagged the overloaded worker every time
  (R ≈ 0.72 for CPU jobs, ≈ 0.15 for I/O jobs, threshold 0.30).
- **ANODE was not faster here.** Its times are within a few percent of default HDFS, inside the run-to-run noise.
  All nodes share one physical machine, so reading a block from another node costs almost nothing, and Hadoop
  already runs fewer tasks on the slow node by itself. Where a block is stored barely changes the job time.
- **HR-Pro v1 made overloaded WordCount 34–44% slower.** Removing the overloaded node entirely threw away capacity
  it still had.
- **HR-Pro v2** ([`hrpro_v2.py`](agents/python/hrpro_v2.py)) shrinks a risky node's share and scales its YARN task
  slots instead of removing it. It reduced the damage but did not beat default HDFS, and with only 1 slot the slow
  node sometimes ran no map tasks at all.

**Takeaway.** On a single-host testbed, capacity-aware *placement* gives no measurable gain, and evicting nodes
hurts. The paper's setting (separate machines with a real network between them) is where placement should matter.
Testing on a multi-machine cluster is the next step.

## How it works

![Architecture](docs/images/architecture.svg)

**ANODE (the paper).** After each job, an agent reads the MapReduce job history and computes a *Normalised Duration
Time* for every node. That gives each node a capacity `Cᵢ`. Our custom HDFS placement policy then sends each new block
to a node chosen with probability `Cᵢ / ΣC`, so faster nodes store, and therefore process, more of the data.

**HR-Pro (our extension).** ANODE only knows the past. HR-Pro adds four things:

1. **Live telemetry.** Before each job, read CPU, memory and I/O-wait on every worker (`psutil`) and compute a
   risk score `R = α·CPU + β·memory + γ·IO-wait`.
2. **Workload-aware weights.** CPU-bound jobs use `R = 0.65·CPU + 0.30·mem + 0.05·IO`. I/O-bound jobs use
   `R = 0.10·CPU + 0.20·mem + 0.70·IO` (see [`worker_health.py`](agents/python/worker_health.py)).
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

The demo runs a simplified model of the cluster so the idea is easy to see. It is a teaching tool, not a benchmark:
its times are simulated, not measured. The model assumes data placement controls where work runs; the real
benchmark above shows that on a single host it mostly does not.

### 2. Python simulator (Python 3.9+, no packages needed)

The same model as the demo, from the command line:

```bash
python simulator/anode_sim.py --all --scenario test2
```

```text
Scenario test2: worker1 throttled to 50% CPU, worker3 CPU-stressed after history was recorded
  worker3: risk(cpu job)=0.71  risk(io job)=0.18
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

The system was developed on a VM cluster in our college lab:

- Ubuntu 20.04 VMs: 1 master (NameNode, ResourceManager, JobHistory Server) and 4 workers (DataNode + NodeManager)
- Hadoop 3.4.1, Java 11, HDFS replication 3
- Workloads: Hadoop's example jobs (WordCount, Sort, TeraSort, Sleep, Grep) and Apache Mahout (K-Means, Naive Bayes),
  the same workload types the ANODE paper uses
- Straggler: worker 1 capped at 50% CPU; for HR-Pro tests, worker 3 additionally runs CPU stress (`yes` loops)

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
scripts/           Smoke test and lab helper scripts
tests/             Simulator and HR-Pro v2 tests
results/           Raw benchmark results (runs.csv, raw.log, summary.md) per GitHub Actions run
docs/              Design notes and images; dev-notes/ holds working notes
```

## Paper and credits

- **Paper:** V. P. Verma, S. Kumar and N. S. Naik, "Adaptive Node-Oriented Data Placement for Heterogeneous Hadoop
  Clusters," *IEEE Access*, 2025. [doi:10.1109/ACCESS.2025.3565759](https://doi.org/10.1109/ACCESS.2025.3565759)
- **Implementation and HR-Pro extension:** Tushar Venkat Challa and M. A. Jawad Ali Khan, Big Data Systems project, 2026.
