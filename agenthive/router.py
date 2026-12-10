"""The router: the hash ring, the control loop that keeps agents on the right pod,
and the dashboard.

  GET  /                          the live dashboard
  WS   /ws                        dashboard feed (map frames, ring, events)
  GET  /api/state                 pods, ring, last rebalance, counters
  POST /api/pods                  add a pod                    {}
  DELETE /api/pods/{name}         drain and remove a pod
  POST /api/pods/{name}/crash     kill a pod with no warning
  GET  /api/agents                every agent: name, emoji, role, ring slot
  POST /api/agents                spawn agents                 {"count": 10}
  GET  /api/agents/{id}           an agent's full memory, fetched from the pod that holds it
  POST /api/agents/{id}/chat      talk to an agent             {"visitor": "Sam", "text": "hi"}
  POST /agents/{id}/message       agent-to-agent messages (pods call this)
  GET  /metrics                   Prometheus metrics

Run it:  python -m agenthive.router      (MEMBERSHIP=local|docker|k8s, REDIS_URL, PORT)
"""

import asyncio
import json
import logging
import os
import random
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import Body, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from . import membership, store
from .agent import make_agent
from .reconcile import plan
from .ring import AgentRing, count_moves, modulo_owner
from .town import HEIGHT, PLACES, WIDTH

log = logging.getLogger("router")
STATIC = Path(__file__).parent / "static"

ROUTED = Counter("agenthive_messages_routed_total", "Messages routed to agents", ["kind", "cross_pod"])
MOVED = Counter("agenthive_agents_moved_total", "Agents moved between pods", ["how"])
LOST_TICKS = Counter("agenthive_ticks_lost_total", "Agent ticks lost to crashes")
REBALANCES = Counter("agenthive_rebalances_total", "Ring membership changes")
PODS = Gauge("agenthive_pods", "Pods on the ring")
AGENTS = Gauge("agenthive_agents", "Agents in town")
AGENTS_PER_POD = Gauge("agenthive_agents_per_pod", "Agents held per pod", ["pod"])
RECONCILE_SECONDS = Histogram("agenthive_reconcile_seconds", "Time to move agents after a change")
ROUTE_SECONDS = Histogram("agenthive_route_seconds", "Latency of routed requests", ["kind"])


class Router:
    def __init__(self, provider, redis, http=None, seed_agents: int = 48, max_agents: int = 600,
                 initial_pods: int = 3, rng: random.Random = None):
        self.provider = provider
        self.redis = redis
        self.http = http or httpx.AsyncClient(timeout=8)
        self.ring = AgentRing()
        self.urls: dict = {}
        self.seed_agents = seed_agents
        self.max_agents = max_agents
        self.initial_pods = initial_pods
        self.rng = rng or random.Random()
        self.stable = asyncio.Event()
        self.stable.set()
        self.rebalance_lock = asyncio.Lock()
        self.events = deque(maxlen=150)
        self.clients: set = set()
        self.last_rebalance = None
        self.holdings: dict = {}
        self.counts = {"messages": 0, "cross_pod": 0, "visitor_chats": 0, "handoffs": 0, "restores": 0,
                       "lost_ticks": 0, "rebalances": 0}
        self.roster: dict = {}
        self._tasks = []
        self._event_id = 0

    # ---------- events ----------

    async def emit(self, kind: str, text: str, **extra) -> None:
        self._event_id += 1
        event = {"id": self._event_id, "kind": kind, "text": text, "t": time.time(), **extra}
        self.events.append(event)
        await self.broadcast({"type": "event", "event": event})

    async def broadcast(self, message: dict) -> None:
        if not self.clients:
            return
        data = json.dumps(message)
        dead = []
        for ws in list(self.clients):
            try:
                await ws.send_text(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)

    # ---------- ring membership and rebalancing ----------

    async def agent_ids(self) -> list:
        return sorted(await self.redis.smembers(store.AGENTS))

    async def sync_membership(self, force: bool = False) -> None:
        members = await self.provider.members()
        changed = set(members) != set(self.ring.nodes)
        if changed or force:
            await self.rebalance(members, reason="membership" if changed else "self-check")
        else:
            self.urls.update(members)

    async def rebalance(self, members: dict, reason: str = "membership") -> None:
        async with self.rebalance_lock:
            self.stable.clear()
            started = time.perf_counter()
            try:
                before_nodes = self.ring.nodes
                ids = await self.agent_ids()
                before_owner = {i: self.ring.owner(i) for i in ids} if before_nodes else {}
                added = sorted(set(members) - set(before_nodes))
                removed = sorted(set(before_nodes) - set(members))
                for node in removed:
                    self.ring.remove(node)
                for node in added:
                    self.ring.add(node)
                gone_urls = {n: self.urls[n] for n in removed if n in self.urls}
                self.urls = dict(members)
                if added or removed:
                    self.counts["rebalances"] += 1
                    REBALANCES.inc()
                    await self.broadcast({"type": "ring", **self.ring_view()})
                if not self.ring.nodes:
                    return
                stats = await self._move_agents(ids, gone_urls)
                if added or removed:
                    moved_ring = sum(1 for i in ids if before_owner.get(i) and before_owner[i] != self.ring.owner(i))
                    moved_mod = (count_moves(ids, lambda k: modulo_owner(k, before_nodes),
                                             lambda k: modulo_owner(k, self.ring.nodes))
                                 if before_nodes else 0)
                    self.last_rebalance = {
                        "t": time.time(), "added": added, "removed": removed, "agents": len(ids),
                        "moved": moved_ring, "moved_modulo": moved_mod, "ms": round((time.perf_counter() - started) * 1000),
                        "pods_before": len(before_nodes), "pods_after": len(self.ring.nodes), **stats}
                    what = ", ".join([f"{n} joined" for n in added] + [f"{n} left" for n in removed])
                    pct = 100 * moved_ring / len(ids) if ids else 0
                    pct_mod = 100 * moved_mod / len(ids) if ids else 0
                    await self.emit("rebalance", f"{what}: {moved_ring} of {len(ids)} agents moved ({pct:.0f}%). "
                                                 f"hash % N would have moved {moved_mod} ({pct_mod:.0f}%).",
                                    rebalance=self.last_rebalance)
                    RECONCILE_SECONDS.observe(time.perf_counter() - started)
                elif stats["handoffs"] or stats["restores"]:
                    await self.emit("system", f"Self-check fixed {stats['handoffs'] + stats['restores']} misplaced agents")
            finally:
                self.stable.set()
            PODS.set(len(self.ring.nodes))

    async def _held(self) -> dict:
        async def ask(pod, url):
            try:
                r = await self.http.get(f"{url}/internal/agents", timeout=3)
                return pod, set(r.json()["ids"])
            except (httpx.HTTPError, ValueError, KeyError):
                return pod, None

        results = await asyncio.gather(*(ask(p, u) for p, u in self.urls.items()))
        return {p: ids for p, ids in results if ids is not None}

    async def _move_agents(self, ids: list, gone_urls: dict) -> dict:
        """Put every agent on the pod the ring picks, as gently as possible:

        1. live hand-off from a pod still on the ring that holds it
        2. live hand-off from a pod that just left but is still answering (draining)
        3. restore from the last Redis snapshot (the pod crashed: some memories are lost)
        """
        p = plan(ids, self.ring.owner, await self._held())
        stats = {"handoffs": 0, "restores": 0, "lost_ticks": 0, "amnesia": []}
        sem = asyncio.Semaphore(8)

        async def handoff(src, src_url, dst, agent_ids, timeout=8.0):
            """Move agents from src to dst; returns the ids src did not have."""
            async with sem:
                r = await self.http.post(f"{src_url}/internal/export", json={"ids": agent_ids}, timeout=timeout)
                r.raise_for_status()
                states = r.json()["agents"]
                if states:
                    # Owner first: dst would otherwise fence (drop) agents it is not yet the owner of.
                    await self._set_owner([s["id"] for s in states], dst)
                    r = await self.http.post(f"{self.urls[dst]}/internal/import", json={
                        "agents": states, "how": "handoff",
                        "note": f"My memories were handed from {src} to {dst} without missing a beat."})
                    r.raise_for_status()
                stats["handoffs"] += len(states)
                MOVED.labels("handoff").inc(len(states))
                got = {s["id"] for s in states}
                return [i for i in agent_ids if i not in got]

        async def restore(dst, agent_ids, reason):
            async with sem:
                await self._set_owner(agent_ids, dst)
                r = await self.http.post(f"{self.urls[dst]}/internal/restore",
                                         json={"ids": agent_ids, "reason": reason})
                data = r.json()
                stats["restores"] += len(data["restored"])
                MOVED.labels("restore").inc(len(data["restored"]))
                for item in data["restored"]:
                    if item["lost"]:
                        stats["lost_ticks"] += item["lost"]
                        stats["amnesia"].append(item)
                LOST_TICKS.inc(sum(i["lost"] for i in data["restored"]))

        pending = {}  # dst -> ids still to place
        pairs = list(p.handoffs.items())
        results = await asyncio.gather(*(handoff(src, self.urls[src], dst, a) for (src, dst), a in pairs),
                                       return_exceptions=True)
        for res, ((src, dst), agent_ids) in zip(results, pairs):
            # On failure the export already wrote a snapshot (or the pod died): restore instead.
            left = agent_ids if isinstance(res, Exception) else res
            pending.setdefault(dst, []).extend(left)
        for dst, agent_ids in p.restores.items():
            pending.setdefault(dst, []).extend(agent_ids)

        for pod, url in gone_urls.items():
            todo = [(d, a) for d, a in pending.items() if a]
            if not todo:
                break
            results = await asyncio.gather(*(handoff(pod, url, d, a, timeout=2.0) for d, a in todo),
                                           return_exceptions=True)
            for res, (dst, agent_ids) in zip(results, todo):
                if not isinstance(res, Exception):
                    pending[dst] = res

        reason = f"{', '.join(gone_urls)} went down" if gone_urls else "a hiccup"
        await asyncio.gather(*(restore(d, a, reason) for d, a in pending.items() if a))
        await asyncio.gather(*(self.http.post(f"{self.urls[pod]}/internal/drop", json={"ids": a})
                               for pod, a in p.drops.items() if pod in self.urls), return_exceptions=True)

        for item in stats["amnesia"][:6]:
            await self.emit("amnesia", f"{item['name']} was restored from a snapshot and lost "
                                       f"{item['lost']} ticks of memories", agent=item["id"])
        self.counts["handoffs"] += stats["handoffs"]
        self.counts["restores"] += stats["restores"]
        self.counts["lost_ticks"] += stats["lost_ticks"]
        stats["amnesia"] = len(stats["amnesia"])
        return stats

    async def _set_owner(self, ids: list, pod: str) -> None:
        if ids:
            await self.redis.mset({store.owner_key(i): pod for i in ids})

    # ---------- agents ----------

    async def spawn(self, count: int) -> list:
        if not self.ring.nodes:
            raise LookupError("no pods are up yet")
        existing = await self.redis.scard(store.AGENTS)
        count = max(0, min(count, self.max_agents - existing))
        agents = [make_agent(self.rng) for _ in range(count)]
        by_pod = {}
        for a in agents:
            by_pod.setdefault(self.ring.owner(a.id), []).append(a)
        pipe = self.redis.pipeline()
        for a in agents:
            pipe.sadd(store.AGENTS, a.id)
            pipe.hset(store.ROSTER, a.id, json.dumps({"name": a.name, "emoji": a.emoji, "role": a.role}))
            pipe.set(store.owner_key(a.id), self.ring.owner(a.id))
        await pipe.execute()
        await self.stable.wait()
        for pod, group in by_pod.items():
            await self.http.post(f"{self.urls[pod]}/internal/import", json={
                "agents": [a.to_dict() for a in group], "how": "born"})
        await self.refresh_roster()
        if count:
            sample = ", ".join(f"{a.emoji} {a.name}" for a in agents[:4])
            await self.emit("birth", f"{count} new agents moved to town: {sample}{'…' if count > 4 else ''}")
        return [a.id for a in agents]

    async def refresh_roster(self) -> None:
        raw = await self.redis.hgetall(store.ROSTER)
        self.roster = {i: json.loads(v) for i, v in raw.items()}
        await self.broadcast({"type": "roster", "agents": self.roster_view()})

    def roster_view(self) -> dict:
        # An agent's slot depends only on its id, so it never changes when pods come and go.
        return {i: {**v, "slot": self.ring.slot_of(i)} for i, v in self.roster.items()}

    async def route(self, agent_id: str, path: str, body: dict, kind: str) -> tuple:
        """Send a request to whichever pod owns agent_id. Retries while agents are moving."""
        if not await self.redis.sismember(store.AGENTS, agent_id):
            raise HTTPException(404, f"no agent {agent_id}")
        started = time.perf_counter()
        for attempt in range(6):
            await self.stable.wait()
            if not self.ring.nodes:
                raise HTTPException(503, "no pods are up")
            pod = self.ring.owner(agent_id)
            url = self.urls.get(pod)
            try:
                if body is None:
                    r = await self.http.get(f"{url}{path}")
                else:
                    r = await self.http.post(f"{url}{path}", json=body)
                if r.status_code == 200:
                    ROUTE_SECONDS.labels(kind).observe(time.perf_counter() - started)
                    return pod, r.json()
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.15 * (attempt + 1))
        raise HTTPException(503, f"{agent_id} is between pods, try again")

    # ---------- dashboard ----------

    def ring_view(self) -> dict:
        return {"slots": self.ring.slots, "version": self.ring.version, "nodes": self.ring.nodes,
                "arcs": self.ring.arcs(), "vnodes": self.ring.vnode_slots()}

    async def state(self) -> dict:
        try:
            pods = await self.provider.all_pods()
        except Exception as exc:
            log.warning("could not list pods: %s", exc)
            pods = {}
        for n in self.ring.nodes:
            pods.setdefault(n, "running")
        return {
            "provider": self.provider.kind,
            "pods": [{"name": n, "status": s, "on_ring": n in self.ring, "agents": len(self.holdings.get(n, ()))}
                     for n, s in sorted(pods.items(), key=lambda kv: membership.ordinal(kv[0]))],
            "agents": len(self.roster),
            "last_rebalance": self.last_rebalance,
            "counts": self.counts,
            "town": {"width": WIDTH, "height": HEIGHT, "places": [p.to_dict() for p in PLACES]},
        }

    async def frame(self) -> dict:
        raw = await self.redis.hgetall(store.POSITIONS)
        agents = {}
        holdings = {}
        for agent_id, value in raw.items():
            if agent_id not in self.roster:
                continue
            info = json.loads(value)
            agents[agent_id] = [info["x"], info["y"], info["pod"], info["mood"], info.get("talking", "")]
            holdings.setdefault(info["pod"], set()).add(agent_id)
        self.holdings = holdings
        for pod in self.ring.nodes:
            AGENTS_PER_POD.labels(pod).set(len(holdings.get(pod, ())))
        AGENTS.set(len(self.roster))
        return {"type": "frame", "agents": agents}

    # ---------- background loops ----------

    async def membership_loop(self) -> None:
        last_check = 0.0
        while True:
            try:
                now = time.monotonic()
                await self.sync_membership(force=now - last_check > 10)
                if now - last_check > 10:
                    last_check = now
                if self.ring.nodes and self.seed_agents and not await self.redis.scard(store.AGENTS):
                    await self.spawn(self.seed_agents)
            except Exception:
                log.exception("membership loop")
            await asyncio.sleep(1)

    async def events_loop(self) -> None:
        while True:
            try:
                pubsub = self.redis.pubsub()
                await pubsub.subscribe(store.EVENTS)
                async for msg in pubsub.listen():
                    if msg.get("type") != "message":
                        continue
                    data = json.loads(msg["data"])
                    await self.emit(data.pop("kind", "pod"), data.pop("text", ""), **data)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("events loop; reconnecting")
                await asyncio.sleep(1)

    async def frames_loop(self) -> None:
        tick = 0
        while True:
            try:
                frame = await self.frame()
                await self.broadcast(frame)
                tick += 1
                if tick % 4 == 0:
                    await self.broadcast({"type": "state", **await self.state()})
            except Exception:
                log.exception("frames loop")
            await asyncio.sleep(0.5)

    async def start(self, background: bool = True) -> None:
        await self.refresh_roster()
        if self.provider.kind in ("local", "docker"):
            existing = await self.provider.all_pods()
            for _ in range(max(0, self.initial_pods - len(existing))):
                await self.provider.add()
        if background:
            self._tasks = [asyncio.create_task(c) for c in
                           (self.membership_loop(), self.events_loop(), self.frames_loop())]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await self.provider.close()


def create_app(router: Router, background: bool = True) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app):
        await router.start(background)
        yield
        await router.stop()

    app = FastAPI(title="AgentHive router", lifespan=lifespan)
    app.state.router = router

    @app.get("/")
    async def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/healthz")
    async def healthz():
        return {"ok": True}

    @app.get("/metrics")
    async def metrics():
        return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/api/state")
    async def api_state():
        return {**await router.state(), "ring": router.ring_view()}

    @app.post("/api/pods")
    async def add_pod():
        name = await router.provider.add()
        await router.emit("pod", f"Starting {name}…", pod=name)
        return {"pod": name}

    @app.delete("/api/pods/{name}")
    async def remove_pod(name: str):
        try:
            name = await router.provider.remove(name)
        except LookupError as exc:
            raise HTTPException(404, str(exc))
        await router.emit("pod", f"Draining {name}: its agents will be handed off live", pod=name)
        return {"pod": name}

    @app.post("/api/pods/{name}/crash")
    async def crash_pod(name: str):
        try:
            await router.provider.crash(name)
        except LookupError as exc:
            raise HTTPException(404, str(exc))
        await router.emit("crash", f"💥 {name} crashed! Its agents will be restored from their last snapshot",
                          pod=name)
        return {"pod": name}

    @app.post("/api/agents")
    async def spawn(body: dict = Body(default={})):
        try:
            ids = await router.spawn(int(body.get("count", 10)))
        except LookupError as exc:
            raise HTTPException(503, str(exc))
        return {"spawned": ids}

    @app.get("/api/agents")
    async def list_agents():
        return {"agents": router.roster_view()}

    @app.get("/api/agents/{agent_id}")
    async def get_agent(agent_id: str):
        pod, data = await router.route(agent_id, f"/agents/{agent_id}", None, "inspect")
        data["slot"] = router.ring.slot_of(agent_id)
        return data

    @app.post("/api/agents/{agent_id}/chat")
    async def chat(agent_id: str, body: dict = Body(...)):
        visitor = str(body.get("visitor", "a visitor"))[:40]
        text = str(body.get("text", "hi"))[:300]
        pod, data = await router.route(agent_id, f"/agents/{agent_id}/chat",
                                       {"visitor": visitor, "text": text}, "visitor")
        router.counts["visitor_chats"] += 1
        ROUTED.labels("visitor", "false").inc()
        if body.get("quiet"):
            return data
        name = router.roster.get(agent_id, {}).get("name", agent_id)
        await router.emit("visitor", f"{visitor} → {name}: \"{text}\" — \"{data['reply']}\"",
                          agent=agent_id, pod=pod)
        return data

    @app.post("/agents/{agent_id}/message")
    async def message(agent_id: str, body: dict = Body(...)):
        pod, data = await router.route(agent_id, f"/agents/{agent_id}/message", body, "agent")
        cross = body.get("from_pod") != pod
        router.counts["messages"] += 1
        router.counts["cross_pod"] += int(cross)
        ROUTED.labels("agent", str(cross).lower()).inc()
        to_name = router.roster.get(agent_id, {}).get("name", agent_id)
        await router.emit("chat", f"{body.get('from_name')} → {to_name}: \"{body.get('text')}\" — \"{data['reply']}\"",
                          src=body.get("from_id"), dst=agent_id, from_pod=body.get("from_pod"), to_pod=pod,
                          cross=cross)
        return data

    @app.websocket("/ws")
    async def ws(socket: WebSocket):
        await socket.accept()
        router.clients.add(socket)
        try:
            await socket.send_text(json.dumps({"type": "hello", **await router.state(),
                                               "ring": router.ring_view(), "roster": router.roster_view(),
                                               "events": list(router.events)[-60:]}))
            await socket.send_text(json.dumps(await router.frame()))
            while True:
                await socket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            router.clients.discard(socket)

    return app


def main() -> None:
    import uvicorn

    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    port = int(os.environ.get("PORT", "8080"))
    router_url = os.environ.get("ROUTER_URL", f"http://127.0.0.1:{port}")
    router = Router(
        provider=membership.from_env(router_url),
        redis=store.connect(),
        seed_agents=int(os.environ.get("SEED_AGENTS", "48")),
        initial_pods=int(os.environ.get("INITIAL_PODS", "3")),
    )
    uvicorn.run(create_app(router), host="0.0.0.0", port=port, log_level="warning")


if __name__ == "__main__":
    main()
