#!/usr/bin/env python3
"""
ANODE / HR-Pro cluster simulator
================================

A small, dependency-free model of a heterogeneous Hadoop cluster. It lets you
compare three HDFS block placement policies without running Hadoop:

  vanilla  Default HDFS: every block goes to a uniformly random DataNode.
  anode    ANODE (Verma et al., 2025): blocks are drawn from a CDF weighted by
           each node's capacity Ci, learned from *historical* job logs (NDT).
  hrpro    HR-Pro (our extension): before the job, live telemetry gives each
           node a risk score R. Nodes with R > 0.30 are evicted from HDFS and
           YARN. The rest get a hard block quota round(Ci / sum(C) * Btotal).

The model is deliberately simple (one replica per block, map tasks run where
their block lives, one reduce wave). It is a teaching tool that shows *why*
the policies behave differently. Its numbers are not benchmark results.

The web demo (demo/index.html) implements the same model in JavaScript and
uses the same random number generator, so a given seed gives the same result
in both.

Usage:
    python simulator/anode_sim.py                      # default scenario
    python simulator/anode_sim.py --job terasort --runs 500
    python simulator/anode_sim.py --all                # every workload
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# Random numbers: mulberry32, identical in Python and JavaScript
# ---------------------------------------------------------------------------


class Mulberry32:
    def __init__(self, seed: int):
        self.state = seed & 0xFFFFFFFF

    def random(self) -> float:
        self.state = (self.state + 0x6D2B79F5) & 0xFFFFFFFF
        t = self.state
        t = ((t ^ (t >> 15)) * (t | 1)) & 0xFFFFFFFF
        t ^= (t + (((t ^ (t >> 7)) * (t | 61)) & 0xFFFFFFFF)) & 0xFFFFFFFF
        return ((t ^ (t >> 14)) & 0xFFFFFFFF) / 4294967296


# ---------------------------------------------------------------------------
# Cluster and workload model
# ---------------------------------------------------------------------------

RISK_THRESHOLD = 0.30
SLOTS_PER_NODE = 2          # map containers per NodeManager
SECONDS_PER_BLOCK = 4.0     # one 128 MB block on a healthy, idle node
JOB_OVERHEAD_S = 12.0       # AM start-up, commit, etc.


@dataclass
class Node:
    name: str
    cpu_speed: float = 1.0   # hardware speed (0.5 = throttled to 50 %)
    cpu_load: float = 0.0    # background CPU load right now (0..1)
    mem_load: float = 0.0    # memory pressure right now (0..1)
    io_load: float = 0.0     # disk saturation right now (0..1)
    # What ANODE's job history says (recorded on an earlier run).
    hist_cpu_load: float = 0.0
    hist_io_load: float = 0.0


@dataclass
class Workload:
    name: str
    profile: str             # "cpu" or "io"
    cpu_share: float         # fraction of a task's time that is CPU work
    blocks: int              # Btotal = ceil(payload / blocksize)
    reduce_s: float          # reduce phase work on a healthy node


WORKLOADS = {
    "wordcount": Workload("wordcount", "cpu", 0.85, 24, 10.0),
    "kmeans":    Workload("kmeans",    "cpu", 0.90, 16, 6.0),
    "sort":      Workload("sort",      "io",  0.25, 12, 10.0),
    "terasort":  Workload("terasort",  "io",  0.20, 24, 14.0),
}


def test1_cluster() -> list[Node]:
    """Scenario modelled on lab Test 1: worker1 throttled to 50 % CPU."""
    return [
        Node("worker1", cpu_speed=0.5),
        Node("worker2"),
        Node("worker3"),
        Node("worker4"),
    ]


def test2_cluster() -> list[Node]:
    """Scenario modelled on lab Test 2: worker1 throttled to 50 % CPU, and worker3
    sabotaged with a CPU-burning process *after* ANODE's history was recorded."""
    return [
        Node("worker1", cpu_speed=0.5),
        Node("worker2"),
        Node("worker3", cpu_load=1.0, mem_load=0.2, io_load=0.05),
        Node("worker4"),
    ]


SCENARIOS = {"test1": test1_cluster, "test2": test2_cluster}
SCENARIO_TEXT = {
    "test1": "worker1 throttled to 50% CPU",
    "test2": "worker1 throttled to 50% CPU, worker3 CPU-stressed after history was recorded",
}
default_cluster = test2_cluster


def cpu_capacity(speed: float, load: float) -> float:
    # A busy co-located process takes away part of the cores, not all of them.
    return max(0.05, speed * (1.0 - 0.6 * load))


def io_capacity(load: float) -> float:
    return max(0.05, 1.0 - 0.8 * load)


def seconds_per_block(node: Node, job: Workload, historical: bool = False) -> float:
    cpu_l = node.hist_cpu_load if historical else node.cpu_load
    io_l = node.hist_io_load if historical else node.io_load
    cpu = job.cpu_share / cpu_capacity(node.cpu_speed, cpu_l)
    io = (1.0 - job.cpu_share) / io_capacity(io_l)
    return SECONDS_PER_BLOCK * (cpu + io)


# ---------------------------------------------------------------------------
# ANODE: capacities from history (Normalised Duration Time)
# ---------------------------------------------------------------------------

def anode_capacities(nodes: list[Node], job: Workload) -> dict[str, float]:
    """Ci = 1 / NDT_i, normalised so the fastest node is 1.0."""
    ndt = {n.name: seconds_per_block(n, job, historical=True) for n in nodes}
    best = min(ndt.values())
    return {name: best / t for name, t in ndt.items()}


# ---------------------------------------------------------------------------
# HR-Pro: live risk score and workload-aware weights
# ---------------------------------------------------------------------------

# Same alpha/beta/gamma as agents/python/worker_health.py
RISK_WEIGHTS = {"cpu": (0.65, 0.30, 0.05), "io": (0.10, 0.20, 0.70)}


def risk(node: Node, profile: str) -> float:
    a, b, g = RISK_WEIGHTS[profile]
    return a * node.cpu_load + b * node.mem_load + g * node.io_load


def hrpro_weights(nodes: list[Node], job: Workload) -> dict[str, float]:
    caps = anode_capacities(nodes, job)
    return {n.name: (0.0 if risk(n, job.profile) > RISK_THRESHOLD else caps[n.name])
            for n in nodes}


def quotas(weights: dict[str, float], btotal: int) -> dict[str, int]:
    """Deterministic block ceiling, same rounding as the Java policy."""
    total = sum(weights.values())
    q = {k: int(math.floor(w / total * btotal + 0.5)) for k, w in weights.items()}
    drift = btotal - sum(q.values())
    if abs(drift) <= 2:
        top = max(weights, key=lambda k: weights[k])
        q[top] += drift
    return q


# ---------------------------------------------------------------------------
# Placement policies
# ---------------------------------------------------------------------------

def cdf_pick(weights: dict[str, float], rng: Mulberry32) -> str:
    total = sum(weights.values())
    r = rng.random() * total
    acc = 0.0
    last = None
    for k, w in weights.items():
        acc += w
        last = k
        if r <= acc and w > 0:
            return k
    return last


def place(policy: str, nodes: list[Node], job: Workload, rng: Mulberry32) -> dict[str, int]:
    names = [n.name for n in nodes]
    counts = {n: 0 for n in names}
    if policy == "vanilla":
        for _ in range(job.blocks):
            counts[names[int(rng.random() * len(names))]] += 1
    elif policy == "anode":
        caps = anode_capacities(nodes, job)
        for _ in range(job.blocks):
            counts[cdf_pick(caps, rng)] += 1
    elif policy == "hrpro":
        w = hrpro_weights(nodes, job)
        q = quotas(w, job.blocks)
        for _ in range(job.blocks):
            eligible = {k: v for k, v in w.items() if counts[k] < q[k] and v > 0}
            counts[cdf_pick(eligible or w, rng)] += 1
    else:
        raise ValueError(f"unknown policy {policy}")
    return counts


# ---------------------------------------------------------------------------
# Job execution
# ---------------------------------------------------------------------------

@dataclass
class JobResult:
    policy: str
    seconds: float
    blocks: dict[str, int]
    node_finish: dict[str, float] = field(default_factory=dict)
    reducer: str = ""


def run_job(policy: str, nodes: list[Node], job: Workload, rng: Mulberry32) -> JobResult:
    blocks = place(policy, nodes, job, rng)
    finish = {}
    for n in nodes:
        waves = math.ceil(blocks[n.name] / SLOTS_PER_NODE)
        finish[n.name] = waves * seconds_per_block(n, job)
    map_end = max(finish.values())

    # YARN picks a node for the reducer. Without cross-layer eviction it can
    # land on a stressed node; HR-Pro sets vCores=0 on evicted nodes.
    if policy == "hrpro":
        w = hrpro_weights(nodes, job)
        pool = [n for n in nodes if w[n.name] > 0]
    else:
        pool = nodes
    reducer = pool[int(rng.random() * len(pool))]
    reduce_s = job.reduce_s / cpu_capacity(reducer.cpu_speed, reducer.cpu_load)

    total = JOB_OVERHEAD_S + map_end + reduce_s
    return JobResult(policy, total, blocks, finish, reducer.name)


def simulate(job_name: str, runs: int = 300, seed: int = 42,
             nodes: list[Node] | None = None) -> dict[str, dict[str, float]]:
    nodes = nodes or default_cluster()
    job = WORKLOADS[job_name]
    out = {}
    for policy in ("vanilla", "anode", "hrpro"):
        rng = Mulberry32(seed)
        times = sorted(run_job(policy, nodes, job, rng).seconds for _ in range(runs))
        out[policy] = {
            "mean": sum(times) / runs,
            "p95": times[int(0.95 * (runs - 1))],
        }
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--job", choices=sorted(WORKLOADS), default="wordcount")
    p.add_argument("--all", action="store_true", help="run every workload")
    p.add_argument("--runs", type=int, default=300)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--scenario", choices=sorted(SCENARIOS), default="test2",
                   help="test1: worker1 throttled; test2: also worker3 stressed")
    args = p.parse_args()

    nodes = SCENARIOS[args.scenario]()
    print(f"Scenario {args.scenario}: {SCENARIO_TEXT[args.scenario]}")
    for n in nodes:
        print(f"  {n.name}: risk(cpu job)={risk(n, 'cpu'):.2f}  "
              f"risk(io job)={risk(n, 'io'):.2f}")
    print()
    print(f"{'job':<10} {'vanilla':>9} {'anode':>9} {'hrpro':>9}   "
          f"{'anode vs vanilla':>16} {'hrpro vs anode':>15}")
    jobs = sorted(WORKLOADS) if args.all else [args.job]
    for j in jobs:
        r = simulate(j, args.runs, args.seed, nodes)
        v, a, h = (r[k]["mean"] for k in ("vanilla", "anode", "hrpro"))
        print(f"{j:<10} {v:>8.1f}s {a:>8.1f}s {h:>8.1f}s   "
              f"{(v - a) / v:>15.1%} {(a - h) / a:>15.1%}")


if __name__ == "__main__":
    main()
