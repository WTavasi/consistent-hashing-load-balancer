import asyncio
import random

from agenthive.agent import Agent, make_agent
from agenthive.brains import RuleBrain
from agenthive.reconcile import plan
from agenthive.ring import AgentRing, count_moves, modulo_owner

KEYS = [f"agent-{i}" for i in range(3000)]


def ring_of(*nodes):
    r = AgentRing()
    for n in nodes:
        r.add(n)
    return r


def test_same_key_same_owner():
    r = ring_of("hive-0", "hive-1", "hive-2")
    assert [r.owner(k) for k in KEYS[:50]] == [r.owner(k) for k in KEYS[:50]]


def test_load_is_reasonably_even():
    r = ring_of("hive-0", "hive-1", "hive-2", "hive-3")
    counts = {}
    for k in KEYS:
        counts[r.owner(k)] = counts.get(r.owner(k), 0) + 1
    assert max(counts.values()) < 1.6 * len(KEYS) / 4


def test_adding_a_node_only_moves_keys_to_it():
    r = ring_of("hive-0", "hive-1", "hive-2")
    before = {k: r.owner(k) for k in KEYS}
    r.add("hive-3")
    moved = [k for k in KEYS if r.owner(k) != before[k]]
    assert all(r.owner(k) == "hive-3" for k in moved)
    assert 0.1 < len(moved) / len(KEYS) < 0.4


def test_ring_moves_far_fewer_keys_than_modulo():
    old, new = ["hive-0", "hive-1", "hive-2"], ["hive-0", "hive-1", "hive-2", "hive-3"]
    r_old, r_new = ring_of(*old), ring_of(*new)
    ring_moves = count_moves(KEYS, r_old.owner, r_new.owner)
    mod_moves = count_moves(KEYS, lambda k: modulo_owner(k, old), lambda k: modulo_owner(k, new))
    assert ring_moves < 0.5 * mod_moves


def test_arcs_cover_the_whole_ring():
    r = ring_of("hive-0", "hive-1")
    arcs = r.arcs()
    assert arcs[0][0] == 0 and arcs[-1][1] == r.slots - 1
    assert sum(e - s + 1 for s, e, _ in arcs) == r.slots
    owners = r._ring.slot_owners()
    for slot in (0, 17, 2048, r.slots - 1):
        arc_owner = next(n for s, e, n in arcs if s <= slot <= e)
        clockwise = next(owners[(slot + k) % r.slots] for k in range(r.slots) if owners[(slot + k) % r.slots])
        assert arc_owner == clockwise


def test_plan_cases():
    owner = {"a": "p1", "b": "p2", "c": "p2", "d": "p1"}.get
    p = plan(["a", "b", "c", "d"], owner, {"p1": {"a", "b", "x"}, "p2": {"a"}})
    assert p.settled == 1                              # a is on p1 already
    assert dict(p.handoffs) == {("p1", "p2"): ["b"]}   # b is on the wrong pod
    assert dict(p.restores) == {"p2": ["c"], "p1": ["d"]}
    assert sorted(p.drops["p2"]) == ["a"] and p.drops["p1"] == ["x"]  # duplicate and unknown


def test_agent_round_trips_and_walks():
    rng = random.Random(3)
    a = make_agent(rng)
    for _ in range(50):
        a.step(rng)
    b = Agent.from_dict(a.to_dict())
    assert b == a
    assert a.ticks == 50 and all(0 <= v <= 100 for v in a.needs.values())


def test_rule_brain_talks():
    rng = random.Random(1)
    a = make_agent(rng)
    brain = RuleBrain(rng)
    text = asyncio.run(brain.opener(a, "Bo", "Plaza", 0))
    assert text and isinstance(text, str)
    assert asyncio.run(brain.visitor(a, "Sam", "hi")).startswith("Hi Sam")
