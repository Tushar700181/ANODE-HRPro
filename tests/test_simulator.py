"""Checks that the simulator follows the HR-Pro rules used by the agents."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "simulator"))

import anode_sim as sim  # noqa: E402


def test_risk_scores_use_agent_weights():
    w3 = sim.test2_cluster()[2]   # cpu=1.0, mem=0.2, io=0.05
    assert round(sim.risk(w3, "cpu"), 4) == round(0.65 * 1.0 + 0.30 * 0.2 + 0.05 * 0.05, 4)
    assert sim.risk(w3, "cpu") > sim.RISK_THRESHOLD   # evicted for CPU jobs
    assert sim.risk(w3, "io") < sim.RISK_THRESHOLD    # kept for I/O jobs


def test_hrpro_evicts_only_for_cpu_jobs():
    nodes = sim.test2_cluster()
    assert sim.hrpro_weights(nodes, sim.WORKLOADS["wordcount"])["worker3"] == 0.0
    assert sim.hrpro_weights(nodes, sim.WORKLOADS["terasort"])["worker3"] > 0.0


def test_quotas_sum_to_btotal():
    for job in sim.WORKLOADS.values():
        w = sim.hrpro_weights(sim.test2_cluster(), job)
        assert sum(sim.quotas(w, job.blocks).values()) == job.blocks


def test_hrpro_respects_quotas():
    nodes = sim.test2_cluster()
    job = sim.WORKLOADS["wordcount"]
    q = sim.quotas(sim.hrpro_weights(nodes, job), job.blocks)
    for seed in range(20):
        counts = sim.place("hrpro", nodes, job, sim.Mulberry32(seed))
        assert counts == q


def test_throttled_node_gets_fewer_blocks_under_anode():
    caps = sim.anode_capacities(sim.test1_cluster(), sim.WORKLOADS["kmeans"])
    assert caps["worker1"] < caps["worker2"]


def test_policy_ordering_in_test2():
    for job in ("wordcount", "kmeans", "terasort"):
        r = sim.simulate(job, runs=200)
        assert r["hrpro"]["mean"] < r["anode"]["mean"]


def test_rng_is_stable():
    # Same sequence as the JavaScript version in demo/index.html
    rng = sim.Mulberry32(42)
    assert [round(rng.random(), 6) for _ in range(3)] == [0.601104, 0.448291, 0.852466]
