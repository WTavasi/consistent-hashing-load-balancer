"""End-to-end tests: a router and several hive pods, all in one process.

HTTP between them goes through an in-memory transport, Redis is fakeredis,
and background loops are off so each test drives ticks and rebalances itself.
"""

import asyncio
import json
import random

import fakeredis
import httpx

from agenthive import store
from agenthive.brains import RuleBrain
from agenthive.hive import Hive, create_app as hive_app
from agenthive.router import Router, create_app as router_app


class Network(httpx.AsyncBaseTransport):
    """Sends each request to the ASGI app registered for its host; unknown or 'down' hosts refuse."""

    def __init__(self):
        self.apps = {}
        self.down = set()

    async def handle_async_request(self, request):
        host = request.url.host
        if host in self.down or host not in self.apps:
            raise httpx.ConnectError(f"{host} is down", request=request)
        return await httpx.ASGITransport(app=self.apps[host]).handle_async_request(request)


class FakeProvider:
    kind = "fake"

    def __init__(self, cluster):
        self.cluster = cluster

    async def members(self):
        c = self.cluster
        return {n: f"http://{n}" for n, h in c.hives.items() if n not in c.net.down and not h.draining}

    async def all_pods(self):
        return {n: ("crashed" if n in self.cluster.net.down else "running") for n in self.cluster.hives}

    async def add(self):
        return self.cluster.add_hive()

    async def remove(self, name=None):
        return name

    async def crash(self, name):
        self.cluster.net.down.add(name)

    async def close(self):
        pass


class Cluster:
    def __init__(self, pods=3):
        self.server = fakeredis.FakeServer()
        self.net = Network()
        self.http = httpx.AsyncClient(transport=self.net)
        self.hives = {}
        self.router = Router(FakeProvider(self), self.redis(), http=self.http, seed_agents=0,
                             rng=random.Random(7))
        self.net.apps["router"] = router_app(self.router, background=False)
        for _ in range(pods):
            self.add_hive()

    def redis(self):
        return fakeredis.FakeAsyncRedis(server=self.server, decode_responses=True)

    def add_hive(self):
        name = f"hive-{len(self.hives)}"
        hive = Hive(name, self.redis(), "http://router", http=self.http, brain=RuleBrain(random.Random(1)),
                    tick_seconds=0, snapshot_every=5, rng=random.Random(len(self.hives)))
        self.hives[name] = hive
        self.net.apps[name] = hive_app(hive)
        return name

    def live(self):
        return {n: h for n, h in self.hives.items() if n not in self.net.down}

    async def tick(self, n=1):
        for _ in range(n):
            for hive in self.live().values():
                await hive.tick()
            for hive in self.live().values():
                if hive._tasks:
                    await asyncio.gather(*list(hive._tasks), return_exceptions=True)

    def where(self):
        """agent id -> list of live pods holding it."""
        out = {}
        for name, hive in self.live().items():
            for agent_id in hive.agents:
                out.setdefault(agent_id, []).append(name)
        return out

    async def assert_placed(self):
        ids = await self.router.agent_ids()
        where = self.where()
        for agent_id in ids:
            assert where.get(agent_id) == [self.router.ring.owner(agent_id)], (agent_id, where.get(agent_id))


def run(coro):
    return asyncio.run(coro)


def test_agents_live_where_the_ring_says():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        ids = await c.router.spawn(30)
        assert len(ids) == 30
        await c.assert_placed()
        assert all(len(h.agents) > 0 for h in c.hives.values())

    run(go())


def test_adding_a_pod_moves_few_agents_live_and_keeps_their_memories():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        await c.router.spawn(60)
        await c.tick(12)
        before = {a.id: (a.ticks, len(a.memories)) for h in c.hives.values() for a in h.agents.values()}

        c.add_hive()
        await c.router.sync_membership()
        await c.assert_placed()

        r = c.router.last_rebalance
        assert r["added"] == ["hive-3"]
        assert r["restores"] == 0 and r["lost_ticks"] == 0
        assert r["handoffs"] == r["moved"] > 0
        assert r["moved"] < r["moved_modulo"], "the ring should move fewer agents than hash % N"
        assert r["moved"] <= 0.5 * 60
        for agent_id, agent in c.hives["hive-3"].agents.items():
            ticks, memories = before[agent_id]
            assert agent.ticks == ticks
            assert len(agent.memories) >= min(memories + 1, 40)  # plus the "handed over" memory
            assert agent.homes[-1] == {**agent.homes[-1], "pod": "hive-3", "how": "handoff"}

    run(go())


def test_crashed_pod_agents_come_back_from_snapshots():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        await c.router.spawn(45)
        await c.tick(13)  # snapshots every 5 ticks, so some ticks are not yet saved
        victims = set(c.hives["hive-1"].agents)
        assert victims

        await c.router.provider.crash("hive-1")
        await c.router.sync_membership()
        await c.assert_placed()

        r = c.router.last_rebalance
        assert r["removed"] == ["hive-1"]
        assert r["restores"] == len(victims) and r["handoffs"] == 0
        assert r["lost_ticks"] > 0
        restored = [a for h in c.live().values() for a in h.agents.values() if a.id in victims]
        assert any(m["kind"] == "amnesia" for a in restored for m in a.memories)

    run(go())


def test_draining_pod_hands_agents_over_without_losing_anything():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        await c.router.spawn(45)
        await c.tick(13)
        leaving = c.hives["hive-2"]
        count = len(leaving.agents)
        await leaving.drain()  # readyz now fails, but the pod still answers
        await c.router.sync_membership()

        r = c.router.last_rebalance
        assert r["removed"] == ["hive-2"]
        assert r["handoffs"] == count and r["restores"] == 0 and r["lost_ticks"] == 0
        assert not leaving.agents
        c.net.down.add("hive-2")
        await c.assert_placed()

    run(go())


def test_pod_coming_back_gets_its_agents_back():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        await c.router.spawn(45)
        home = {i: c.router.ring.owner(i) for i in await c.router.agent_ids()}
        c.net.down.add("hive-0")
        await c.router.sync_membership()
        c.net.down.discard("hive-0")
        c.hives["hive-0"].agents.clear()  # a restarted pod starts empty
        await c.router.sync_membership()
        await c.assert_placed()
        assert {i: c.router.ring.owner(i) for i in home} == home

    run(go())


def test_pods_fence_agents_they_no_longer_own():
    async def go():
        c = Cluster(2)
        await c.router.sync_membership()
        await c.router.spawn(10)
        hive = c.hives["hive-0"]
        victim = next(iter(hive.agents))
        await hive.redis.set(store.owner_key(victim), "hive-1")
        await hive.tick()
        assert victim not in hive.agents

    run(go())


def test_agents_chat_across_pods_through_the_router():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        await c.router.spawn(60)
        await c.tick(40)
        assert c.router.counts["messages"] > 0
        assert c.router.counts["cross_pod"] > 0
        talkers = [a for h in c.hives.values() for a in h.agents.values() if a.friends]
        assert talkers

    run(go())


def test_router_api_routes_visitor_chat_to_the_owner():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        [agent_id] = await c.router.spawn(1)
        r = await c.http.post(f"http://router/api/agents/{agent_id}/chat",
                              json={"visitor": "Sam", "text": "what's up?"})
        assert r.status_code == 200
        assert r.json()["pod"] == c.router.ring.owner(agent_id)
        r = await c.http.get(f"http://router/api/agents/{agent_id}")
        memories = r.json()["agent"]["memories"]
        assert memories[-1]["kind"] == "visitor"
        r = await c.http.get("http://router/api/state")
        assert r.json()["agents"] == 1 and len(r.json()["ring"]["nodes"]) == 3

    run(go())


def test_router_restart_reconciles_from_what_pods_hold():
    async def go():
        c = Cluster(3)
        await c.router.sync_membership()
        await c.router.spawn(30)
        fresh = Router(FakeProvider(c), c.redis(), http=c.http, seed_agents=0)
        c.net.apps["router"] = router_app(fresh, background=False)
        await fresh.sync_membership()
        assert fresh.last_rebalance["moved"] == 0
        assert fresh.last_rebalance["handoffs"] == 0 and fresh.last_rebalance["restores"] == 0
        await c.assert_placed()

    run(go())


def test_positions_are_published_for_the_map():
    async def go():
        c = Cluster(2)
        await c.router.sync_membership()
        await c.router.spawn(8)
        await c.tick(2)
        raw = await c.router.redis.hgetall(store.POSITIONS)
        assert len(raw) == 8
        assert {json.loads(v)["pod"] for v in raw.values()} <= {"hive-0", "hive-1"}
        frame = await c.router.frame()
        assert len(frame["agents"]) == 8

    run(go())
