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
| **Benchmarked** | 444 real Hadoop jobs on GitHub Actions with all logs published. Honest result: ANODE is 5–10% faster on read-heavy WordCount over a slow network and ties default HDFS elsewhere (after a fix for write-heavy jobs); HR-Pro did not beat ANODE (see [Results](#results)) |
| **Built with** | Java (custom HDFS `BlockPlacementPolicy`), Python (monitoring agents, benchmark drivers), Hadoop 3.4.1 HDFS + YARN + MapReduce, Apache Mahout, Docker, GitHub Actions |
| **Try it** | [Interactive demo](https://tushar700181.github.io/ANODE-HRPro/) in the browser · Python simulator · Dockerised mini cluster |

[![Interactive demo](docs/images/demo.png)](https://tushar700181.github.io/ANODE-HRPro/)

---

## Contents

- [Results](#results)
- [How it works](#how-it-works)
- [Try it yourself](#try-it-yourself)
- [Lab setup](#lab-setup)
- [Limitations and future work](#limitations-and-future-work)
- [Repository layout](#repository-layout)
- [Paper and credits](#paper-and-credits)

## Results

### At a glance

| Question | Answer | Evidence |
|---|---|---|
| Does the ANODE policy place blocks as designed inside real HDFS? | **Yes**, exactly to quota on every run | [Cluster test](#verified-placement-in-real-hdfs) |
| Is ANODE faster than default HDFS? | **A little, in one case.** 5–10% faster on WordCount over a slow network; within noise otherwise | [Benchmark](#benchmark-job-times-reproducible) |
| Did ANODE make anything slower? | **Yes, TeraSort, until we fixed it.** The original policy sent written data over the network (up to 79% slower). With local writes it ties default HDFS | [Run 4](#run-4-fixing-terasort) |
| Is HR-Pro faster than ANODE? | **No**, in none of our tests. Removing or shrinking a busy node lost more time than it saved | [Benchmark](#benchmark-job-times-reproducible) |

![ANODE vs ANODE with local writes: change in job time vs default HDFS](docs/images/results-run4.svg)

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
Each job runs 4 times per policy, in rotating order. Run 3 adds a per-worker network cap (`tc`). The workflow is
[`benchmark.yml`](.github/workflows/benchmark.yml) and the driver is
[`scripts/bench/run_bench.py`](scripts/bench/run_bench.py). Every command and its output are saved.

**Run 3: with a limited network** ([plan, written before the results](docs/benchmark-run3-plan.md),
[GitHub Actions log](https://github.com/Tushar700181/ANODE-HRPro/actions/runs/48372679593)).
Runs 1 and 2 had no network limit, so reading a block from another node was nearly free. Run 3 caps each
worker's outgoing bandwidth (none, 100 Mbit/s, 25 Mbit/s), uses bigger inputs (WordCount 512 MB, TeraSort
4 M rows) and reports every cap. Mean job time in seconds ± standard deviation, 4 runs each, lower is better:

**No cap** ([data](results/run-3-net0/))

| Scenario | Job | Default HDFS | ANODE | HR-Pro v1 | HR-Pro v2 |
|---|---|--:|--:|--:|--:|
| Slow node | WordCount | 132.2 ± 6.4 | 128.1 ± 2.5 | 128.8 ± 7.2 | 129.5 ± 9.4 |
| Slow node | TeraSort | 96.8 ± 9.4 | 91.9 ± 2.0 | 97.4 ± 4.8 | 91.1 ± 9.0 |
| Slow node + overload | WordCount | 145.7 ± 7.4 | 144.8 ± 14.6 | 214.0 ± 7.3 | 192.4 ± 23.4 |
| Slow node + overload | TeraSort | 113.9 ± 11.5 | 111.6 ± 5.5 | 114.5 ± 9.4 | 108.5 ± 6.2 |

**100 Mbit/s** ([data](results/run-3-net100/))

| Scenario | Job | Default HDFS | ANODE | HR-Pro v1 | HR-Pro v2 |
|---|---|--:|--:|--:|--:|
| Slow node | WordCount | 107.9 ± 3.6 | 105.5 ± 2.3 | 107.1 ± 4.1 | 106.3 ± 7.2 |
| Slow node | TeraSort | 86.7 ± 6.5 | 94.7 ± 5.1 | 99.8 ± 8.4 | 110.3 ± 13.3 |
| Slow node + overload | WordCount | 122.5 ± 5.2 | 125.0 ± 6.7 | 174.4 ± 2.3 | 158.1 ± 23.1 |
| Slow node + overload | TeraSort | 90.6 ± 6.7 | 103.0 ± 6.9 | 97.9 ± 3.4 | 102.0 ± 2.9 |

**25 Mbit/s** ([data](results/run-3-net25/))

| Scenario | Job | Default HDFS | ANODE | HR-Pro v1 | HR-Pro v2 |
|---|---|--:|--:|--:|--:|
| Slow node | WordCount | 111.8 ± 6.8 | 100.5 ± 3.2 | 102.3 ± 2.6 | 121.6 ± 16.2 |
| Slow node | TeraSort | 94.9 ± 10.4 | 164.1 ± 11.3 | 168.2 ± 51.2 | 160.2 ± 24.5 |
| Slow node + overload | WordCount | 129.5 ± 9.3 | 121.8 ± 4.9 | 164.8 ± 1.6 | 165.1 ± 17.6 |
| Slow node + overload | TeraSort | 102.8 ± 9.1 | 161.1 ± 13.2 | 152.6 ± 10.0 | 161.6 ± 19.3 |

![Run 3: ANODE vs default HDFS per network cap](docs/images/results-run3.svg)

Earlier runs without a cap, smaller inputs: [run 1](results/run-1/), [run 2](results/run-2/). They gave the same
picture as the "no cap" table.

**What we found**

- **The mechanisms work.** ANODE measured the throttled worker at 28–42% of the speed of the others and gave it
  fewer blocks, exactly matching the quotas. HR-Pro's live check flagged the overloaded worker every time
  (R ≈ 0.72 for CPU jobs, threshold 0.30).
- **ANODE helps WordCount when the network is slow.** At 25 Mbit/s it was 10% faster than default HDFS with a
  slow node (100.5 s vs 111.8 s) and 6% faster with an overloaded node too. With a faster network, or none, the
  gap shrinks to 0–5%, inside the run-to-run noise.
- **ANODE hurts TeraSort when the network is slow** (57–73% slower at 25 Mbit/s, 9–14% at 100 Mbit/s). Our
  explanation, confirmed in run 4 below: TeraSort writes as much data as it reads, and our policy picks a target
  node for every block it writes, while default HDFS keeps the first copy on the node that wrote it. On a slow
  network those extra remote writes cost more than better placement saves.
- **HR-Pro did not beat ANODE.** Removing the overloaded node (v1) made overloaded WordCount 27–48% slower in
  every run. Shrinking its share (v2) was no better. The overloaded node was busy, not broken: it still did
  useful work, and giving Hadoop fewer tasks there also gave it a smaller share of that node's CPU. The few
  places where HR-Pro looks faster than ANODE are within the noise.

#### Run 4: fixing TeraSort

[Plan, written before the results](docs/benchmark-run4-plan.md) ·
[GitHub Actions log](https://github.com/Tushar700181/ANODE-HRPro/actions/runs/49694205366).
Run 4 tests the explanation above with an opt-in *local writes* mode in the Java policy: a block written by a
worker stays on that worker while it is under its ANODE quota, as default HDFS would do. The run also tries HR-Pro
with local writes and **without** cutting the busy node's task slots. Same set-up as run 3, 4 runs each:

**100 Mbit/s** ([data](results/run-4-net100/))

| Scenario | Job | Default HDFS | ANODE | ANODE + local writes | HR-Pro + local writes |
|---|---|--:|--:|--:|--:|
| Slow node | WordCount | 109.8 ± 1.7 | 110.4 ± 2.8 | 110.5 ± 3.4 | 109.2 ± 3.3 |
| Slow node | TeraSort | 88.0 ± 8.4 | 105.1 ± 13.4 | 89.8 ± 4.0 | 88.2 ± 4.6 |
| Slow node + overload | WordCount | 130.1 ± 15.6 | 126.0 ± 7.5 | 153.0 ± 27.7 | 126.7 ± 7.6 |
| Slow node + overload | TeraSort | 91.3 ± 2.7 | 102.7 ± 3.6 | 89.5 ± 3.6 | 96.9 ± 7.2 |

**25 Mbit/s** ([data](results/run-4-net25/))

| Scenario | Job | Default HDFS | ANODE | ANODE + local writes | HR-Pro + local writes |
|---|---|--:|--:|--:|--:|
| Slow node | WordCount | 114.3 ± 4.6 | 108.6 ± 5.7 | 108.1 ± 4.5 | 107.2 ± 6.2 |
| Slow node | TeraSort | 108.8 ± 11.9 | 166.3 ± 22.9 | 112.5 ± 3.2 | 112.9 ± 13.7 |
| Slow node + overload | WordCount | 128.0 ± 5.9 | 123.9 ± 10.1 | 124.2 ± 11.4 | 132.2 ± 13.1 |
| Slow node + overload | TeraSort | 110.5 ± 9.6 | 197.4 ± 26.8 | 109.3 ± 6.9 | 111.6 ± 3.8 |

- **The explanation was right.** With local writes, TeraSort went from 13–79% slower than default HDFS to within
  ±4% of it, at both network speeds and in both scenarios.
- **WordCount is unchanged by the fix,** as expected: its input is uploaded from outside the workers, so the
  local-writes rule does not apply to it. At 25 Mbit/s ANODE was again faster than default (5%, against 10% in
  run 3). One "ANODE + local writes" WordCount run at 100 Mbit/s took 193 s against 130–145 s for the other three;
  we kept it, which is why that cell's mean and spread are high.
- **HR-Pro still did not beat ANODE.** With local writes and full task slots it was within ±3% of ANODE in 5 of
  8 cells, 17% faster in the cell with the outlier above, and 7–8% slower in the other two. That is noise, not a
  gain.

**Takeaway.** With local writes, ANODE was not meaningfully slower than default HDFS in our tests (apart from the
one outlier run) and was 5–10% faster on a read-heavy job over a slow network. HR-Pro's live risk check works, but steering work away from a busy,
healthy node did not pay off. Testing on separate machines with a real network is the next step.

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
its times are simulated, not measured. The model assumes data placement fully controls where work runs; the real
benchmark above found a much smaller and narrower effect.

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

These percentages come from the simplified model, **not from a measurement**. For measured numbers see
[Results](#results). Run the tests with `pip install pytest && pytest tests`.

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

The lab's benchmark drivers, helper scripts and notes are kept in [`lab/`](lab/) for the record. The lab runs were
not logged well enough to publish, so this README only reports the reproducible benchmark above. Hadoop configs and
the lab's per-workload node weights are in [`config/hadoop/`](config/hadoop/).

## Limitations and future work

- **One machine, not a cluster.** All benchmark nodes share one GitHub runner's CPU, memory and disk; the network
  is emulated with `tc`. The paper used separate machines. Running the benchmark on 3–4 real VMs is the most useful
  next step.
- **Local writes are opt-in.** The fix from run 4 is enabled by a third line, `local`, in a workload's weights
  file, so earlier runs stay reproducible. It should be the default for any real use.
- **HR-Pro's reaction.** Evicting or shrinking a node that is busy but healthy hurt. Reacting only to nodes that
  are actually failing (memory exhaustion, a failing disk) is untested.
- **Small inputs.** WordCount reads 512 MB and TeraSort 400 MB, so a full benchmark fits in a few hours on free runners.

## Repository layout

```text
patches/java/      Custom HDFS block placement policy + YARN agent (Java)
agents/python/     ANODE and HR-Pro agents (the benchmark uses worker_health.py, hrpro_v2.py)
scripts/bench/     Reproducible benchmark driver (run_bench.py)
scripts/           Docker smoke test
results/           Raw benchmark results (runs.csv, raw.log, summary.md) per GitHub Actions run
docker/            Dockerfile and compose files (mini, benchmark and full clusters)
simulator/         Dependency-free simulator of the three placement policies
demo/              Interactive web demo (GitHub Pages)
tests/             Simulator and HR-Pro v2 tests
config/hadoop/     Hadoop configs and per-workload node weights from the lab cluster
docs/              Design notes, benchmark plan, images
lab/               Archive of the original lab scripts and notes (not maintained)
```

## Paper and credits

- **Paper:** V. P. Verma, S. Kumar and N. S. Naik, "Adaptive Node-Oriented Data Placement for Heterogeneous Hadoop
  Clusters," *IEEE Access*, 2025. [doi:10.1109/ACCESS.2025.3565759](https://doi.org/10.1109/ACCESS.2025.3565759)
- **Implementation and HR-Pro extension:** Tushar Venkat Challa and M. A. Jawad Ali Khan, Big Data Systems project, 2026.
