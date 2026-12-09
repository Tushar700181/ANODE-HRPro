"""
HR-Pro v2: proportional control instead of eviction.

Lessons from benchmark run 1 (results/benchmark-run-1):
  * ANODE only changes where blocks are *stored*. YARN still gives every
    NodeManager the same number of task slots, so a slow node keeps taking
    tasks (reading the data remotely) and drags the job out.
  * HR-Pro v1 removed any node with live risk R > 0.30 from HDFS and YARN.
    An overloaded node still has useful capacity, so removing it made jobs
    slower (WordCount +34 %).

v2 therefore:
  1. Effective capacity   E_i = C_i * max(FLOOR, 1 - R_i)
     (C_i from ANODE's job history, R_i from the live health check).
  2. HDFS block weights   = E_i  (same Java placement policy and quotas).
  3. YARN task slots      = max(1, round(MAX_SLOTS * E_i / max(E))).
     The fastest node keeps all its slots; slower nodes get fewer, so task
     scheduling follows the same capacities as data placement.

Pure functions, no I/O: used by scripts/bench/run_bench.py and tested in
tests/test_hrpro_v2.py.
"""

FLOOR = 0.2


def effective_capacity(capacity, risk):
    """capacity, risk: dict node -> float. Returns dict node -> E_i."""
    return {n: round(capacity[n] * max(FLOOR, 1.0 - risk.get(n, 0.0)), 4) for n in capacity}


def task_slots(effective, max_slots):
    """Number of YARN containers each node may run, proportional to E_i."""
    top = max(effective.values())
    if top <= 0:
        return {n: max_slots for n in effective}
    return {n: max(1, min(max_slots, round(max_slots * e / top))) for n, e in effective.items()}
