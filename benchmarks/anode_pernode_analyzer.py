#!/usr/bin/env python3
"""
ANODE Per-Node Task Time Analyzer (REST API + Job Tracker)
===========================================================
Uses the Hadoop MapReduce JobHistory Server REST API to extract per-node
task execution times — matching the methodology in Verma et al. (2025).

The paper's Table 2 / Fig 5 shows "Execution times (seconds) per node"
specifically the SLOWEST NODE's time for Default vs ANODE placement.

Job tracking:
  Demo scripts write job IDs to /home/hadoop/anode_job_tracker.txt
  Analyzer reads from this file for accurate job identification.

Usage:
  python3 anode_pernode_analyzer.py                    # 3-way: all 3 tracked jobs
  python3 anode_pernode_analyzer.py --mode 2way-paper  # last 2 tracked jobs
  python3 anode_pernode_analyzer.py --mode 2way-hrpro  # last 2 tracked jobs
"""

import urllib.request, json, csv, sys, os, argparse
from datetime import datetime
from collections import defaultdict

JHS_BASE    = "http://hadoop-master:19888/ws/v1/history/mapreduce"
TRACKER     = os.path.expanduser("~/anode_job_tracker.txt")

# ── REST helpers ────────────────────────────────────────────────────────────

def api_get(url):
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            return json.loads(r.read().decode())
    except Exception as e:
        print(f"  [ERROR] API: {url}\n  {e}")
        return None

def get_all_jobs():
    data = api_get(f"{JHS_BASE}/jobs")
    return (data or {}).get("jobs", {}).get("job", []) or []

def get_tasks(job_id):
    data = api_get(f"{JHS_BASE}/jobs/{job_id}/tasks")
    return (data or {}).get("tasks", {}).get("task", []) or []

def get_task_attempts(job_id, task_id):
    data = api_get(f"{JHS_BASE}/jobs/{job_id}/tasks/{task_id}/attempts")
    return (data or {}).get("taskAttempts", {}).get("taskAttempt", []) or []

# ── Job tracker helpers (for demo scripts) ──────────────────────────────────

def get_latest_job_id():
    """Query JHS for the most recently completed job and return its ID."""
    jobs = sorted(get_all_jobs(), key=lambda j: j.get("finishTime", 0))
    return jobs[-1]["id"] if jobs else None

def record_job(label):
    """
    Get the latest completed job from JHS and append it to the tracker file.
    Call this immediately after a MapReduce job finishes.
    label: 'vanilla' | 'base_anode' | 'hr_pro'
    """
    jid = get_latest_job_id()
    if jid:
        with open(TRACKER, "a") as f:
            f.write(f"{label}={jid}\n")
        print(f"  [TRACKER] Recorded {label} → {jid}")
    else:
        print("  [TRACKER][WARN] Could not get latest job ID.")

def clear_tracker():
    """Call at the start of a demo run to reset tracking."""
    with open(TRACKER, "w") as f:
        f.write("")

def read_tracker():
    """Read tracked job IDs. Returns dict: {label -> job_id}"""
    jobs = {}
    if not os.path.exists(TRACKER):
        return jobs
    with open(TRACKER) as f:
        for line in f:
            line = line.strip()
            if "=" in line:
                label, jid = line.split("=", 1)
                jobs[label.strip()] = jid.strip()
    return jobs

# ── Per-node analysis ───────────────────────────────────────────────────────

def analyze_job(job_id, job_name="?"):
    print(f"  Fetching tasks for: {job_id} ({job_name})...")
    tasks = get_tasks(job_id)
    if not tasks:
        print("  [WARN] No tasks found.")
        return {}

    node_times = defaultdict(list)
    map_n, red_n = 0, 0
    for task in tasks:
        tid   = task.get("id", "")
        ttype = task.get("type", "")
        tstate= task.get("state", "")
        if tstate != "SUCCEEDED" or ttype not in ("MAP", "REDUCE"):
            continue
        for att in get_task_attempts(job_id, tid):
            if att.get("state") != "SUCCEEDED":
                continue
            node = att.get("nodeHttpAddress", "").split(":")[0] or "unknown"
            s, f = att.get("startTime", 0), att.get("finishTime", 0)
            if f > s:
                if ttype == "MAP":
                    node_times[node].append((f - s) / 1000.0)
                    map_n += 1
                elif ttype == "REDUCE":
                    red_n += 1
    print(f"  ✔ {map_n} MAP, {red_n} REDUCE tasks across nodes (Reducers excluded from times)")
    return dict(node_times)

def summarize(node_times):
    return {
        node: {
            "count": len(t),
            "total": round(sum(t), 2),
            "max":   round(max(t), 2),
            "avg":   round(sum(t)/len(t), 2),
        }
        for node, t in node_times.items()
    }

def slowest(summary):
    return max((v["max"] for v in summary.values()), default=0.0)

def print_table(summary, label):
    s = slowest(summary)
    print(f"\n  Per-Node ({label}):")
    print(f"  {'NODE':<25} {'TASKS':>6} {'MAX(s)':>8} {'AVG(s)':>8} {'TOTAL(s)':>10}")
    print("  " + "-"*62)
    for node in sorted(summary.keys()):
        v = summary[node]
        flag = " ← STRAGGLER" if v["max"] == s else ""
        print(f"  {node:<25} {v['count']:>6} {v['max']:>8.2f} {v['avg']:>8.2f} {v['total']:>10.2f}{flag}")
    print(f"\n  Slowest node: {s:.2f}s")
    return s

def pct(a, ref):
    return f"{((ref-a)/ref*100):.1f}%" if ref > 0 else "N/A"

# ── Comparison modes ─────────────────────────────────────────────────────────

def run_comparison(job_map, phases):
    """
    job_map: dict {phase_label -> job_id}
    phases:  ordered list of labels to compare
    """
    print("\n" + "="*70)
    print("  PER-NODE ANALYSIS  (Table 2 / Fig.5  — Verma et al. 2025 Format)")
    print("="*70)
    print(f"  Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")

    # Check JHS
    if not get_all_jobs():
        print("[ERROR] Job History Server unreachable at hadoop-master:19888")
        print("  Start: mapred --daemon start historyserver")
        return

    results = {}
    for phase in phases:
        jid = job_map.get(phase)
        if not jid:
            print(f"\n[WARN] No job ID tracked for '{phase}'. Skipping.")
            results[phase] = 0.0
            continue
        print(f"\n{'─'*60}")
        print(f"  PHASE: {phase}  [job: {jid}]")
        print(f"{'─'*60}")
        nt = analyze_job(jid)
        if not nt:
            results[phase] = 0.0
            continue
        sm = summarize(nt)
        results[phase] = print_table(sm, phase)

    # Save CSV
    vals = [results.get(p, 0) for p in phases]
    out = os.path.expanduser("~/anode_pernode_results.csv")
    with open(out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Phase"] + phases)
        w.writerow(["SlowestNode_s"] + [f"{v:.2f}" for v in vals])
    print(f"\n  Saved → {out}")

# ── Main ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="3way",
                    choices=["3way", "2way-paper", "2way-hrpro", "3way-tracked"],
                    help="Comparison mode")
    ap.add_argument("--vanilla",   help="Vanilla job ID (override)")
    ap.add_argument("--base",      help="Base ANODE job ID (override)")
    ap.add_argument("--hrpro",     help="HR-Pro job ID (override)")
    args = ap.parse_args()

    tracked = read_tracker()

    if args.vanilla: tracked["vanilla"]   = args.vanilla
    if args.base:    tracked["base_anode"] = args.base
    if args.hrpro:   tracked["hr_pro"]    = args.hrpro

    if args.mode == "2way-paper":
        phases = ["Vanilla", "Base ANODE"]
        job_map = {
            "Vanilla":    tracked.get("vanilla"),
            "Base ANODE": tracked.get("base_anode"),
        }
        run_comparison(job_map, phases)

    elif args.mode == "2way-hrpro":
        phases = ["Base ANODE", "ANODE HR-Pro"]
        job_map = {
            "Base ANODE":  tracked.get("base_anode"),
            "ANODE HR-Pro": tracked.get("hr_pro"),
        }
        run_comparison(job_map, phases)

    else:  # 3way or 3way-tracked
        phases = ["Vanilla", "Base ANODE", "ANODE HR-Pro"]
        job_map = {
            "Vanilla":     tracked.get("vanilla"),
            "Base ANODE":  tracked.get("base_anode"),
            "ANODE HR-Pro": tracked.get("hr_pro"),
        }
        run_comparison(job_map, phases)
