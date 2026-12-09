import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "agents", "python"))

import hrpro_v2 as v2  # noqa: E402

CAP = {"w1": 0.344, "w2": 0.905, "w3": 1.0}   # capacities from benchmark run 1


def test_no_load_keeps_anode_capacities():
    assert v2.effective_capacity(CAP, {}) == CAP


def test_overloaded_node_shrinks_but_stays():
    e = v2.effective_capacity(CAP, {"w3": 0.72})
    assert 0 < e["w3"] < CAP["w3"]
    assert e["w3"] == round(1.0 * 0.28, 4)


def test_floor_keeps_some_capacity():
    assert v2.effective_capacity({"a": 1.0}, {"a": 0.99})["a"] == v2.FLOOR


def test_slots_follow_capacity():
    assert v2.task_slots(CAP, 3) == {"w1": 1, "w2": 3, "w3": 3}


def test_every_node_keeps_at_least_one_slot():
    assert min(v2.task_slots({"a": 0.01, "b": 1.0}, 3).values()) == 1
