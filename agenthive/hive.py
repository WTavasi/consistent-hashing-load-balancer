"""A hive pod: holds a slice of the town's agents in memory and runs them.

The router decides which agents live here (by the hash ring) and moves them in
and out with /internal/import, /internal/export and /internal/restore. Every
tick the pod moves its agents, publishes where they are, and every few ticks
writes a snapshot of each one to Redis.

Run it:  python -m agenthive.hive        (POD_NAME, PORT, REDIS_URL, ROUTER_URL)
"""

import asyncio
import json
import logging
import os
import random
import socket
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import Body, FastAPI, HTTPException, Response

from . import store
from .agent import Agent, stable_fraction
from .brains import make_brain

log = logging.getLogger("hive")


def burn_cpu(ms: float) -> None:
    """Stand-in for model inference, so visitor traffic shows up as CPU and the HPA can react."""
    end = time.perf_counter() + ms / 1000
    x = 0
    while time.perf_counter() < end:
        x = (x * 31 + 7) % 1_000_003


class Hive:
    def __init__(self, pod: str, redis, router_url: str, http=None, brain=None,
                 tick_seconds: float = 1.0, snapshot_every: int = 10, think_ms: float = 0,
                 rng: random.Random = None):
        self.pod = pod
        self.redis = redis
        self.router_url = router_url.rstrip("/")
        self.http = http or httpx.AsyncClient(timeout=8)
        self.brain = brain or make_brain()
        self.tick_seconds = tick_seconds
        self.snapshot_every = snapshot_every
        self.think_ms = think_ms
        self.rng = rng or random.Random()
        self.agents: dict = {}
        self.draining = False
        self.lock = asyncio.Lock()
        self.ticks = 0
        self._tasks: set = set()
        self._loop_task = None

    # ---------- helpers ----------

    async def publish(self, kind: str, text: str, **extra) -> None:
        event = {"kind": kind, "text": text, "pod": self.pod, "t": time.time(), **extra}
        await self.redis.publish(store.EVENTS, json.dumps(event))

    def _summary(self, a: Agent) -> str:
        data = a.summary(self.pod)
        data["name"] = a.name
        return json.dumps(data)

    async def _snapshot(self, agents) -> None:
        if not agents:
            return
        pipe = self.redis.pipeline()
        for a in agents:
            pipe.set(store.snapshot_key(a.id), json.dumps(a.to_dict()))
        await pipe.execute()

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    # ---------- the simulation ----------

    async def tick(self) -> None:
        chats = []
        async with self.lock:
            self.ticks += 1
            ids = list(self.agents)
            if ids:
                owners = await self.redis.mget([store.owner_key(i) for i in ids])
                for agent_id, owner in zip(ids, owners):
                    if owner and owner != self.pod:
                        # The router has given this agent to another pod: stop running it here,
                        # so two pods never run (and snapshot) the same agent.
                        a = self.agents.pop(agent_id)
                        await self.publish("fenced", f"{self.pod} dropped {a.name}: now owned by {owner}",
                                           agent=agent_id)
            if not self.agents:
                return

            world = await self.redis.hgetall(store.POSITIONS)
            here = {}
            for agent_id, raw in world.items():
                info = json.loads(raw)
                here.setdefault(_place_id(info["x"], info["y"]), []).append((agent_id, info.get("name", "?")))

            due = []
            for a in self.agents.values():
                for text in a.step(self.rng):
                    if self.rng.random() < 0.15:  # sample, or the feed is all walking
                        self._spawn(self.publish("walk", text, agent=a.id))
                if (a.ticks + int(stable_fraction(a.id) * self.snapshot_every)) % self.snapshot_every == 0:
                    due.append(a)
                if a.wants_to_chat(self.rng):
                    nearby = [p for p in here.get(a.place.id if a.place else None, []) if p[0] != a.id]
                    if nearby:
                        friends = [p for p in nearby if a.friends.get(p[0], {}).get("score", 0) > 0]
                        partner = self.rng.choice(friends if friends and self.rng.random() < 0.6 else nearby)
                        a.chat_cooldown = 6 + self.rng.randint(0, 6)
                        a.talking_to = partner[0]
                        chats.append((a.id, partner[0], partner[1]))

            pipe = self.redis.pipeline()
            pipe.hset(store.POSITIONS, mapping={a.id: self._summary(a) for a in self.agents.values()})
            await pipe.execute()
            await self._snapshot(due)

        for speaker, target, target_name in chats:
            self._spawn(self.start_chat(speaker, target, target_name))

    async def start_chat(self, speaker_id: str, target_id: str, target_name: str) -> None:
        a = self.agents.get(speaker_id)
        if a is None or a.place is None:
            return
        place = a.place.name
        score = a.friends.get(target_id, {}).get("score", 0)
        text = await self.brain.opener(a, target_name, place, score)
        try:
            resp = await self.http.post(f"{self.router_url}/agents/{target_id}/message", json={
                "from_id": a.id, "from_name": a.name, "from_pod": self.pod, "text": text, "place": place})
            resp.raise_for_status()
            reply = resp.json()["reply"]
        except (httpx.HTTPError, KeyError, ValueError) as exc:
            log.info("chat %s -> %s failed: %s", speaker_id, target_id, exc)
            return
        a = self.agents.get(speaker_id)
        if a is None:  # moved to another pod while waiting for the answer
            return
        a.remember("chat", f'Said to {target_name} at the {place}: "{text}" They answered: "{reply}"')
        a.befriend(target_id, target_name, 1 if self.rng.random() < 0.8 else -1)
        a.needs["social"] = min(100.0, a.needs["social"] + 12)

    async def hear(self, agent_id: str, msg: dict) -> dict:
        a = self.agents.get(agent_id)
        if a is None:
            raise KeyError(agent_id)
        friendly = 1 if (self.rng.random() < 0.75 or a.trait in ("upbeat", "chatty")) else -1
        score = a.befriend(msg["from_id"], msg["from_name"], friendly)
        reply = await self.brain.reply(a, msg["from_name"], msg["text"], msg.get("place", "town"), score)
        a = self.agents.get(agent_id) or a
        a.remember("heard", f'{msg["from_name"]} said at the {msg.get("place", "town")}: "{msg["text"]}" '
                            f'I answered: "{reply}"')
        a.needs["social"] = min(100.0, a.needs["social"] + 8)
        a.talking_to = msg["from_id"]
        return {"reply": reply, "pod": self.pod}

    async def visitor_chat(self, agent_id: str, visitor: str, text: str) -> dict:
        a = self.agents.get(agent_id)
        if a is None:
            raise KeyError(agent_id)
        if self.think_ms:
            await asyncio.to_thread(burn_cpu, self.think_ms)
        reply = await self.brain.visitor(a, visitor, text)
        a = self.agents.get(agent_id) or a
        a.remember("visitor", f'A visitor, {visitor}, said "{text}". I told them: "{reply}"')
        return {"reply": reply, "pod": self.pod, "brain": self.brain.name}

    # ---------- moving agents in and out ----------

    async def import_agents(self, states: list, how: str, note: str = "") -> int:
        async with self.lock:
            for state in states:
                a = Agent.from_dict(state)
                a.moved_to(self.pod, how)
                if note:
                    a.remember("moved", note)
                self.agents[a.id] = a
            await self._snapshot([self.agents[s["id"]] for s in states])
        return len(states)

    async def export_agents(self, ids: list) -> list:
        async with self.lock:
            out = [self.agents.pop(i) for i in ids if i in self.agents]
            await self._snapshot(out)
        return [a.to_dict() for a in out]

    async def restore_agents(self, ids: list, reason: str) -> dict:
        async with self.lock:
            raw = await self.redis.mget([store.snapshot_key(i) for i in ids]) if ids else []
            last_seen = await self.redis.hmget(store.POSITIONS, ids) if ids else []
            restored, missing = [], []
            for agent_id, snap, seen in zip(ids, raw, last_seen):
                if snap is None:
                    missing.append(agent_id)
                    continue
                a = Agent.from_dict(json.loads(snap))
                lost = max(0, json.loads(seen)["tick"] - a.ticks) if seen else 0
                a.moved_to(self.pod, "restored")
                if lost:
                    a.remember("amnesia", f"Woke up on {self.pod} after {reason}. "
                                          f"The last {lost} ticks of my life are a blur.")
                else:
                    a.remember("moved", f"Picked up by {self.pod} after {reason}. Nothing forgotten.")
                self.agents[a.id] = a
                restored.append({"id": a.id, "name": a.name, "lost": lost})
            await self._snapshot([self.agents[r["id"]] for r in restored])
        return {"restored": restored, "missing": missing}

    async def drop_agents(self, ids: list) -> int:
        async with self.lock:
            return sum(1 for i in ids if self.agents.pop(i, None) is not None)

    async def drain(self, wait: float = 0) -> dict:
        """Stop taking agents, save everyone, and optionally wait for the router to move them out."""
        if not self.draining:
            self.draining = True
            await self._snapshot(list(self.agents.values()))
            await self.publish("pod", f"{self.pod} is draining: handing {len(self.agents)} agents to its neighbours")
        deadline = time.monotonic() + wait
        while self.agents and time.monotonic() < deadline:
            await asyncio.sleep(0.25)
        return {"pod": self.pod, "remaining": len(self.agents)}

    # ---------- lifecycle ----------

    async def run(self) -> None:
        while True:
            started = time.monotonic()
            try:
                await self.tick()
            except Exception:
                log.exception("tick failed")
            await asyncio.sleep(max(0.05, self.tick_seconds - (time.monotonic() - started)))

    async def start(self) -> None:
        await self.publish("pod", f"{self.pod} is up")
        if self.tick_seconds > 0:
            self._loop_task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        if self._loop_task:
            self._loop_task.cancel()
        # A plain SIGTERM (no drain first) still saves everyone, so a graceful stop loses nothing.
        await self._snapshot(list(self.agents.values()))


def _place_id(x: float, y: float):
    from .town import place_at

    p = place_at(x, y)
    return p.id if p else None


def create_app(hive: Hive) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app):
        await hive.start()
        yield
        await hive.stop()

    app = FastAPI(title=f"AgentHive pod {hive.pod}", lifespan=lifespan)
    app.state.hive = hive

    @app.get("/healthz")
    async def healthz():
        return {"pod": hive.pod, "ok": True}

    @app.get("/readyz")
    async def readyz(response: Response):
        if hive.draining:
            response.status_code = 503
        return {"pod": hive.pod, "ready": not hive.draining, "agents": len(hive.agents)}

    @app.get("/internal/agents")
    async def held():
        return {"pod": hive.pod, "ids": sorted(hive.agents), "draining": hive.draining}

    @app.post("/internal/import")
    async def do_import(body: dict = Body(...)):
        n = await hive.import_agents(body["agents"], body.get("how", "handoff"), body.get("note", ""))
        return {"pod": hive.pod, "imported": n}

    @app.post("/internal/export")
    async def do_export(body: dict = Body(...)):
        return {"pod": hive.pod, "agents": await hive.export_agents(body["ids"])}

    @app.post("/internal/restore")
    async def do_restore(body: dict = Body(...)):
        return {"pod": hive.pod, **await hive.restore_agents(body["ids"], body.get("reason", "a crash"))}

    @app.post("/internal/drop")
    async def do_drop(body: dict = Body(...)):
        return {"pod": hive.pod, "dropped": await hive.drop_agents(body["ids"])}

    # GET as well as POST, so a Kubernetes preStop httpGet hook can call it.
    @app.api_route("/internal/drain", methods=["GET", "POST"])
    async def do_drain(wait: float = 0):
        return await hive.drain(wait)

    @app.get("/agents/{agent_id}")
    async def get_agent(agent_id: str):
        a = hive.agents.get(agent_id)
        if a is None:
            raise HTTPException(404, f"{agent_id} does not live on {hive.pod}")
        return {"pod": hive.pod, "mood": a.mood, "persona": a.persona, "agent": a.to_dict()}

    @app.post("/agents/{agent_id}/message")
    async def message(agent_id: str, body: dict = Body(...)):
        try:
            return await hive.hear(agent_id, body)
        except KeyError:
            raise HTTPException(404, f"{agent_id} does not live on {hive.pod}")

    @app.post("/agents/{agent_id}/chat")
    async def chat(agent_id: str, body: dict = Body(...)):
        try:
            return await hive.visitor_chat(agent_id, body.get("visitor", "a stranger"), body.get("text", "hi"))
        except KeyError:
            raise HTTPException(404, f"{agent_id} does not live on {hive.pod}")

    return app


def main() -> None:
    import uvicorn

    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(name)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    pod = os.environ.get("POD_NAME") or socket.gethostname()
    hive = Hive(
        pod=pod,
        redis=store.connect(),
        router_url=os.environ.get("ROUTER_URL", "http://localhost:8080"),
        tick_seconds=float(os.environ.get("TICK_SECONDS", "1.0")),
        snapshot_every=int(os.environ.get("SNAPSHOT_EVERY", "10")),
        think_ms=float(os.environ.get("THINK_MS", "15")),
    )
    uvicorn.run(create_app(hive), host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
                log_level="warning", timeout_graceful_shutdown=20)


if __name__ == "__main__":
    main()
