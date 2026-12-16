#!/usr/bin/env python3
"""
Reproducible benchmark: default HDFS vs ANODE vs HR-Pro.

Runs on the Docker benchmark cluster (docker/docker-compose.bench.yml):
1 master + 3 workers, each pinned to its own CPU core.

  worker1  limited to half a core           -> slow node, always
  worker2  full core                        -> healthy
  worker3  full core                        -> healthy during ANODE's training,
                                               overloaded in scenario "overload"

Scenarios
  slow-node  worker1 is slow, nothing else is wrong.
  overload   worker1 is slow AND worker3 runs 2 CPU-burning processes. They start
             after ANODE's history was recorded, so ANODE does not know about them.

Policies
  default    weights file says "default": stock HDFS random placement.
  anode      capacities Ci learned from a training run (mean map-task time per
             node, read from the JobHistory server). Placed by the Java policy
             with per-node block quotas.
  hrpro      same capacities, but before each run the agent's live health check
             (agents/python/worker_health.py --pinned) scores every worker. A
             worker with R > 0.30 gets weight 0 in HDFS and 0 memory / 0 vCores
             in YARN for the duration of the job.

Network
  --net-mbit N caps each worker's outgoing bandwidth at N Mbit/s with a tc token
  bucket on eth0 (0 = no cap). Without a cap all containers share one host, so
  reading a block from another node is nearly free and block placement cannot
  matter. On a real cluster a remote read crosses the network. The cap is set
  once, before training, and is the same for every policy.

Every command and its output go to raw.log. Each run is a row in runs.csv.
summary.md is built only from runs.csv.

Usage
  python3 scripts/bench/run_bench.py --reps 3 --out results/bench
  python3 scripts/bench/run_bench.py --quick --reps 1 --out /tmp/bench   # smoke run
"""

import argparse
import csv
import json
import math
import re
import shlex
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "agents" / "python"))
import hrpro_v2  # noqa: E402

MASTER = "hadoop-master"
WORKERS = ["hadoop-worker1", "hadoop-worker2", "hadoop-worker3"]
STRESSED = "hadoop-worker3"
JAR = "/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar"
JHS = "http://localhost:19888/ws/v1/history/mapreduce"
BLOCK = 16 * 1024 * 1024
NM_MEMORY, NM_VCORES = 1536, 2
RISK_THRESHOLD = 0.30
FLAGS = "-Dmapreduce.map.speculative=false -Dmapreduce.reduce.speculative=false"
POLICIES = ["default", "anode", "hrpro", "hrpro2", "anode-local", "hrpro-local"]
SLOT_MB = 512
SCENARIOS = ["slow-node", "overload"]

LOG = None


def log(msg):
    line = f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}"
    print(line, flush=True)
    LOG.write(line + "\n")
    LOG.flush()


def run(cmd, check=True, timeout=1800):
    LOG.write(f"$ {cmd}\n")
    p = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    LOG.write(p.stdout + p.stderr + f"(exit {p.returncode})\n")
    LOG.flush()
    if check and p.returncode != 0:
        raise RuntimeError(f"command failed ({p.returncode}): {cmd}\n{p.stderr[-2000:]}")
    return p.stdout + p.stderr


def dx(container, cmd, **kw):
    return run(f"docker exec {container} bash -c {shlex.quote(cmd)}", **kw)


def jhs(path):
    with urllib.request.urlopen(f"{JHS}{path}", timeout=30) as r:
        return json.load(r)


# ---------------------------------------------------------------- cluster ---

def wait_for_cluster():
    for _ in range(90):
        rep = dx(MASTER, "hdfs dfsadmin -report 2>/dev/null | grep 'Live datanodes' || true", check=False)
        nms = dx(MASTER, "yarn node -list 2>/dev/null | grep -c RUNNING || true", check=False)
        live = int((re.findall(r"\((\d+)\)", rep) or ["0"])[0])
        if live >= 3 and int(nms.strip().splitlines()[-1] or 0) >= 3:
            dx(MASTER, "hdfs dfsadmin -safemode wait")
            return
        time.sleep(5)
    raise RuntimeError("cluster did not come up")


def worker_ips():
    return {w: run(f"docker inspect -f '{{{{range .NetworkSettings.Networks}}}}{{{{.IPAddress}}}}{{{{end}}}}' {w}").strip()
            for w in WORKERS}


def node_ids():
    out = dx(MASTER, "yarn node -list 2>/dev/null")
    return {m.group(1): m.group(0).strip() for m in re.finditer(r"^\s*(hadoop-worker\d):\d+", out, re.M)}


def set_yarn_capacity(node, memory, vcores):
    dx(MASTER, f"yarn rmadmin -updateNodeResource {node_ids()[node]} {memory} {vcores}")


def limit_network(mbit):
    for c in WORKERS:
        dx(c, "tc qdisc del dev eth0 root 2>/dev/null || true", check=False)
        if mbit > 0:
            dx(c, f"tc qdisc add dev eth0 root tbf rate {mbit}mbit burst 256kb latency 100ms")
        log(f"  {c} eth0: " + dx(c, "tc qdisc show dev eth0").strip())


def start_stress():
    dx(STRESSED, "pkill -x yes || true", check=False)
    run(f"docker exec -d {STRESSED} bash -c 'for i in 1 2; do timeout 3600 yes > /dev/null & done; wait'")
    time.sleep(5)


def stop_stress():
    dx(STRESSED, "pkill -x yes || true", check=False)
    time.sleep(3)


def risk(node, profile):
    return float(dx(node, f"python3 /opt/anode/agents/worker_health.py --type {profile} --pinned").strip().splitlines()[-1])


# -------------------------------------------------------------- workloads ---

class Workload:
    def __init__(self, name, profile):
        self.name, self.profile = name, profile
        self.input = f"/bench/{name}/in"
        self.output = f"/bench/{name}/out"


class WordCount(Workload):
    def __init__(self, size_mb):
        super().__init__("wordcount", "cpu")
        self.size = size_mb * 1024 * 1024
        self.btotal = math.ceil(self.size / BLOCK)

    def prepare_local(self):
        dx(MASTER, "cd /tmp && rm -f corpus.txt && while [ $(stat -c%s corpus.txt 2>/dev/null || echo 0) -lt "
                   f"{self.size} ]; do cat /opt/hadoop/LICENSE.txt /opt/hadoop/NOTICE.txt /opt/hadoop/README.txt "
                   f">> corpus.txt; done; truncate -s {self.size} corpus.txt")

    def place(self):
        dx(MASTER, f"hdfs dfs -rm -r -f -skipTrash {self.input}; hdfs dfs -mkdir -p {self.input} && "
                   f"hdfs dfs -D dfs.blocksize={BLOCK} -D dfs.replication=1 -put /tmp/corpus.txt {self.input}/part-0")

    def job(self):
        return f"yarn jar {JAR} wordcount {FLAGS} {self.input} {self.output}"


class TeraSort(Workload):
    MAPS = 6

    def __init__(self, rows):
        super().__init__("terasort", "io")
        self.rows = rows
        per_map = rows // self.MAPS * 100
        self.btotal = self.MAPS * math.ceil(per_map / BLOCK)

    def prepare_local(self):
        pass

    def place(self):
        dx(MASTER, f"hdfs dfs -rm -r -f -skipTrash {self.input}; yarn jar {JAR} teragen {FLAGS} "
                   f"-Ddfs.blocksize={BLOCK} -Ddfs.replication=1 -Dmapreduce.job.maps={self.MAPS} "
                   f"{self.rows} {self.input}")

    def job(self):
        return f"yarn jar {JAR} terasort {FLAGS} -Dmapreduce.job.reduces=2 {self.input} {self.output}"


# ---------------------------------------------------------------- policy ----

_reset_counter = [0]


def write_weights(wl, weights, mode=""):
    text = "default" if weights is None else ",".join(f"{k}:{v:.4f}" for k, v in weights.items())
    dx(MASTER, f"printf '%s\\n%s\\n%s\\n' '{text}' '{wl.btotal}' '{mode}' > /home/hadoop/{wl.name}.xml")
    # The Java policy keeps per-workload block counters and resets them when it
    # sees a different workload. Write one tiny "sleep" file to force a reset.
    _reset_counter[0] += 1
    dx(MASTER, "printf 'hadoop-worker1:1.0,hadoop-worker2:0.5\\n1\\n' > /home/hadoop/sleep.xml; "
               "echo reset > /tmp/reset.txt; hdfs dfs -mkdir -p /bench/reset/sleep && "
               f"hdfs dfs -D dfs.replication=1 -put -f /tmp/reset.txt /bench/reset/sleep/r{_reset_counter[0]}")


def block_counts(path, ips):
    out = dx(MASTER, f"hdfs fsck {path} -files -blocks -locations 2>/dev/null", check=False)
    found = re.findall(r"DatanodeInfoWithStorage\[([0-9.]+):", out)
    return {w: found.count(ip) for w, ip in ips.items()}


def map_times(job_id):
    """Per worker: (startTime, finishTime) in seconds of each successful map attempt, from the JobHistory server."""
    for _ in range(30):
        try:
            tasks = jhs(f"/jobs/{job_id}/tasks?type=m")["tasks"]["task"]
            break
        except Exception:
            time.sleep(2)
    else:
        raise RuntimeError(f"job {job_id} not in JobHistory")
    per_node = {w: [] for w in WORKERS}
    for t in tasks:
        att = jhs(f"/jobs/{job_id}/tasks/{t['id']}/attempts")["taskAttempts"]["taskAttempt"]
        ok = [a for a in att if a["state"] == "SUCCEEDED"]
        if ok:
            host = ok[0]["nodeHttpAddress"].split(":")[0]
            if host in per_node:
                per_node[host].append((ok[0]["startTime"] / 1000.0, ok[0]["finishTime"] / 1000.0))
    return per_node


def run_job(wl):
    dx(MASTER, f"hdfs dfs -rm -r -f -skipTrash {wl.output}")
    t0 = time.time()
    out = dx(MASTER, wl.job())
    wall = time.time() - t0
    job_id = re.findall(r"Running job: (job_\d+_\d+)", out)[-1]
    for _ in range(30):
        try:
            j = jhs(f"/jobs/{job_id}")["job"]
            if j.get("finishTime"):
                break
        except Exception:
            pass
        time.sleep(2)
    job_s = (j["finishTime"] - j["submitTime"]) / 1000.0
    return wall, job_s, job_id


def train(wl, ips):
    """ANODE training run: default placement, no overload. Ci = fastest mean map time / node's mean map time."""
    stop_stress()
    for attempt in range(5):
        write_weights(wl, None)
        wl.place()
        _, _, job_id = run_job(wl)
        times = map_times(job_id)
        if all(times[w] for w in WORKERS):
            break
        log(f"  training run {job_id}: a worker ran no maps, retrying")
    else:
        raise RuntimeError("training never produced map times for every worker")
    # NDT: busy seconds per map task (all blocks are the same size). Busy time is the
    # union of the node's task intervals, so running 2 tasks at once is not double counted.
    ndt = {w: busy_seconds(times[w]) / len(times[w]) for w in WORKERS}
    best = min(ndt.values())
    caps = {w: round(best / ndt[w], 4) for w in WORKERS}
    log(f"  history {wl.name}: busy s per map task {json.dumps({w: round(v, 2) for w, v in ndt.items()})} -> Ci {caps}")
    return {"job_id": job_id, "busy_s_per_task": ndt, "tasks": {w: len(times[w]) for w in WORKERS},
            "capacity": caps}


def busy_seconds(intervals):
    total, end = 0.0, None
    for a, b in sorted(intervals):
        if end is None or a > end:
            total += b - a
            end = b
        elif b > end:
            total += b - end
            end = b
    return total


def one_run(wl, policy, scenario, history, ips):
    risks, evicted, slots = {}, [], {}
    if scenario == "overload":
        start_stress()
    else:
        stop_stress()
    mode = "local" if policy.endswith("-local") else ""
    if policy == "default":
        weights = None
    elif policy in ("anode", "anode-local"):
        weights = dict(history[wl.name]["capacity"])
    elif policy == "hrpro-local":
        # v2 capacities (shrink a risky node's share), locality-first writes,
        # and NO change to YARN task slots.
        risks = {w: risk(w, wl.profile) for w in WORKERS}
        weights = hrpro_v2.effective_capacity(history[wl.name]["capacity"], risks)
    elif policy == "hrpro2":
        risks = {w: risk(w, wl.profile) for w in WORKERS}
        weights = hrpro_v2.effective_capacity(history[wl.name]["capacity"], risks)
        slots = hrpro_v2.task_slots(weights, NM_MEMORY // SLOT_MB)
    else:
        risks = {w: risk(w, wl.profile) for w in WORKERS}
        weights = {w: (0.0 if risks[w] > RISK_THRESHOLD else history[wl.name]["capacity"][w]) for w in WORKERS}
        evicted = [w for w in WORKERS if weights[w] == 0.0]
        if len(evicted) == len(WORKERS):
            raise RuntimeError("every worker over threshold")
    write_weights(wl, weights, mode)
    for w in evicted:
        set_yarn_capacity(w, 0, 0)
    for w, n in slots.items():
        set_yarn_capacity(w, n * SLOT_MB, max(1, min(NM_VCORES, n)))
    try:
        wl.place()
        blocks = block_counts(wl.input, ips)
        wall, job_s, job_id = run_job(wl)
        maps = {w: len(v) for w, v in map_times(job_id).items()}
    finally:
        for w in set(evicted) | set(slots):
            set_yarn_capacity(w, NM_MEMORY, NM_VCORES)
        if scenario == "overload":
            stop_stress()
    return dict(wall_s=round(wall, 1), job_s=round(job_s, 1), job_id=job_id, blocks=blocks,
                risk=risks, evicted=evicted, slots=slots, maps=maps)


# --------------------------------------------------------------- summary ----

def summarize(rows, out):
    lines = ["| Scenario | Workload | Policy | Runs | Job time (s), mean ± sd | vs default | vs ANODE |",
             "|---|---|---|--:|--:|--:|--:|"]
    for sc in SCENARIOS:
        for wl in sorted({r["workload"] for r in rows}):
            means = {}
            for pol in POLICIES:
                vals = [float(r["job_s"]) for r in rows if r["scenario"] == sc and r["workload"] == wl and r["policy"] == pol]
                if not vals:
                    continue
                means[pol] = statistics.mean(vals)
                sd = statistics.stdev(vals) if len(vals) > 1 else 0.0
                vs_def = "" if pol == "default" or "default" not in means else \
                    f"{(means['default'] - means[pol]) / means['default'] * 100:+.1f}%"
                base = "anode-local" if pol.endswith("-local") else "anode"
                vs_an = "" if not pol.startswith("hrpro") or base not in means else \
                    f"{(means[base] - means[pol]) / means[base] * 100:+.1f}% vs {base}"
                lines.append(f"| {sc} | {wl} | {pol} | {len(vals)} | {means[pol]:.1f} ± {sd:.1f} | {vs_def} | {vs_an} |")
    note = ("\nPositive % = faster. Job time = JobHistory finishTime - submitTime. "
            "Raw per-run data: runs.csv; every command and its output: raw.log.\n")
    (out / "summary.md").write_text("\n".join(lines) + "\n" + note)
    return "\n".join(lines)


def main():
    global LOG
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--out", default="results/bench")
    ap.add_argument("--quick", action="store_true", help="small data sizes, for a fast check")
    ap.add_argument("--workloads", default="wordcount,terasort")
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--policies", default=",".join(POLICIES))
    ap.add_argument("--net-mbit", type=int, default=0, help="cap each worker's outgoing bandwidth (0 = no cap)")
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    LOG = open(out / "raw.log", "w")
    all_wl = {"wordcount": WordCount(128 if args.quick else 512),
              "terasort": TeraSort(1_000_000 if args.quick else 4_000_000)}
    wls = [all_wl[n] for n in args.workloads.split(",")]
    scenarios = args.scenarios.split(",")
    POLICIES[:] = args.policies.split(",")

    log(f"benchmark start: reps={args.reps} quick={args.quick} net_mbit={args.net_mbit} "
        f"workloads={[w.name for w in wls]} scenarios={scenarios}")
    wait_for_cluster()
    limit_network(args.net_mbit)
    ips = worker_ips()
    run(f"docker exec {MASTER} nproc; docker inspect -f '{{{{.Name}}}} cpuset={{{{.HostConfig.CpusetCpus}}}} "
        f"nanocpus={{{{.HostConfig.NanoCpus}}}}' {MASTER} {' '.join(WORKERS)}; nproc; free -m")
    for wl in wls:
        wl.prepare_local()

    log("training ANODE history (no overload)")
    history = {wl.name: train(wl, ips) for wl in wls}
    (out / "history.json").write_text(json.dumps(history, indent=2))

    fields = ["rep", "scenario", "workload", "policy", "job_s", "wall_s", "job_id",
              "blocks_w1", "blocks_w2", "blocks_w3", "maps_w1", "maps_w2", "maps_w3",
              "risk_w1", "risk_w2", "risk_w3", "evicted", "slots"]
    rows = []
    with open(out / "runs.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for rep in range(1, args.reps + 1):
            k = rep % len(POLICIES)
            order = POLICIES[k:] + POLICIES[:k]   # rotate to spread drift
            for sc in scenarios:
                for wl in wls:
                    for pol in order:
                        r = one_run(wl, pol, sc, history, ips)
                        row = {"rep": rep, "scenario": sc, "workload": wl.name, "policy": pol,
                               "job_s": r["job_s"], "wall_s": r["wall_s"], "job_id": r["job_id"],
                               **{f"blocks_w{i + 1}": r["blocks"][w] for i, w in enumerate(WORKERS)},
                               **{f"maps_w{i + 1}": r["maps"][w] for i, w in enumerate(WORKERS)},
                               **{f"risk_w{i + 1}": r["risk"].get(w, "") for i, w in enumerate(WORKERS)},
                               "evicted": " ".join(r["evicted"]),
                               "slots": " ".join(f"{w[-1]}:{n}" for w, n in r["slots"].items())}
                        writer.writerow(row)
                        f.flush()
                        rows.append(row)
                        log(f"rep {rep} {sc:9} {wl.name:9} {pol:7} job={r['job_s']:6.1f}s blocks={r['blocks']} "
                            f"maps={r['maps']} evicted={r['evicted']} slots={r['slots']}")
    table = summarize(rows, out)
    print("\n" + table)
    log("benchmark done")


if __name__ == "__main__":
    sys.exit(main())
