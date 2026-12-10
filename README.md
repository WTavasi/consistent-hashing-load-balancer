# AgentHive

**A town of AI agents whose memories live inside Kubernetes pods, with a
consistent hashing load balancer deciding which pod holds each agent.**

![The AgentHive dashboard: agents on the town map colored by the pod holding them, the hash ring, and the pods panel](docs/agenthive.png)

## What is it?

AgentHive is a small simulated town. Dozens of agents walk between the café,
the library, the lab and the park, get hungry and tired, start conversations
with whoever is nearby, remember what was said, and make friends. You can
click any agent to read its memories or talk to it.

The interesting part is **where those memories live**. There is no central
database holding the agents while they run. Each agent lives in the memory
(RAM) of exactly one server, called a *hive pod*. A town of 48 agents on 3 pods
means each pod is running about 16 of them.

That raises the question every real distributed system has to answer:
**which pod should hold which agent, and what happens when pods come and go?**

AgentHive answers it with the **consistent hash ring** from this repository's
load balancer (`lb/hash_ring.py`). The router hashes each agent's ID onto the
ring and the agent lives on whichever pod owns that point. When you add a pod,
drain one, crash one, or let Kubernetes autoscale, the ring changes and some
agents have to move. The dashboard shows you every move as it happens: who
moved, how they got there, and what they forgot on the way.

### Why consistent hashing matters here

The simple way to spread agents over pods is `hash(agent_id) % number_of_pods`.
It works until the number of pods changes. Then almost every agent's answer
changes and nearly the whole town has to pack up and move.

With a consistent hash ring, a pod joining or leaving only affects the agents
on its own part of the ring, roughly 1 in N. In a measured run, when one of 3
pods crashed, the ring moved **31%** of agents; `% N` would have moved **73%**.
The dashboard's *Last rebalance* panel shows this comparison after every change.

This is the same problem real systems solve when nodes hold state and requests
carry a stable key:

| System | Stable key | State held on the node |
|---|---|---|
| LLM serving (vLLM, SGLang, llm-d routers) | conversation / prompt prefix | KV cache on the GPU |
| Multiplayer games, Discord, Figma | room / document ID | live room and connections |
| CDNs and caches (memcached, Varnish) | URL | cached bytes |
| API gateways | API key | rate-limit counters |
| Dynamo, Cassandra, Riak | partition key | the data itself |
| **AgentHive** | **agent ID** | **the agent's memories, mood, friendships** |

## What you can do

- **Watch the town.** Each dot is an agent, colored by the pod holding its
  memory. A dashed line between two talking agents means the conversation
  crossed pods: the message went through the router, which used the ring to
  find the listener.
- **Read an agent's mind.** Click a dot to see its memories, friends, needs,
  and every pod it has lived on and how it got there (`born`, `handoff`,
  `restored`). Talk to it; the reply comes from whichever pod owns it.
- **Add a pod.** About 1/N of the agents are handed over to it live, with
  nothing forgotten.
- **Drain a pod.** A graceful exit. The pod stops taking agents and the router
  moves each one to its new owner over HTTP.
- **Crash a pod.** No warning. Its agents turn grey, then reappear on their new
  owners, restored from their last Redis snapshot and missing a few seconds of
  memories. They notice ("The last 7 ticks of my life are a blur"). When the
  pod comes back under the same name, it takes the same slots on the ring and
  its old agents return to it.
- **Autoscale.** Turn on the Kubernetes autoscaler and send a crowd of
  visitors. CPU rises, pods are added, the ring changes, and agents move while
  traffic keeps flowing.

## How it fits together

```
                 browser (dashboard, visitors)
                            │  WebSocket + REST
                            ▼
                ┌──────────────────────────┐   watches pods / scales StatefulSet
                │          router          │◄──────────────── Kubernetes API
                │ hash ring · reconciler   │
                └──────────────────────────┘
          owner(agent_id) │        ▲ agent-to-agent messages are routed
                          ▼        │ through the ring too
      ┌───────────┐  ┌───────────┐  ┌───────────┐  ┌───────────┐
      │  hive-0   │  │  hive-1   │  │  hive-2   │  │  hive-3   │   StatefulSet
      │ 14 agents │  │ 12 agents │  │ 11 agents │  │ 11 agents │   (HPA scales it)
      │  in RAM   │  │  in RAM   │  │  in RAM   │  │  in RAM   │
      └─────┬─────┘  └─────┬─────┘  └─────┬─────┘  └─────┬─────┘
            └──── snapshots, ownership leases, events ───┘
                               Redis
```

| Part | What it does | Built with |
|---|---|---|
| **Hash ring** (the engine) | Maps every agent ID to a pod | `lb/hash_ring.py`, the consistent hashing load balancer |
| **Router** | Routes requests and agent-to-agent messages, watches pods, moves agents when the ring changes, serves the dashboard | FastAPI, httpx, WebSockets |
| **Hive pods** | Run their agents every tick, snapshot them to Redis, hand them over on request | FastAPI, uvicorn |
| **Redis** | Snapshots, ownership records, the event feed | Redis |
| **Platform** | Runs the pods as local processes, Docker containers, or Kubernetes pods | Docker, Docker Compose, kind, StatefulSet, HPA, PodDisruptionBudget, RBAC |
| **Observability** | Agents per pod, moves, memories lost, routing latency | Prometheus metrics |
| **Agent brains** | Templates by default; optionally a real model | Claude API or Ollama |

## Run it

Needs Python 3.11+ and Redis on `localhost:6379`
(`brew install redis && redis-server`, or `make -C agenthive redis` to run one in Docker).

### 1. Local processes (fastest)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python -m agenthive.router          # starts 3 hive pods as child processes
```

Open http://localhost:8080. In a second terminal, send some visitors:

```bash
python -m agenthive.visitors --router http://localhost:8080 --rps 30
```

### 2. Docker Compose

```bash
docker compose -f agenthive/docker-compose.yml up --build
```

The router starts each hive pod as its own container through the Docker socket,
so Add, Drain and Crash create, stop and kill real containers.

### 3. Kubernetes with kind

Needs Docker, [kind](https://kind.sigs.k8s.io/) and kubectl.

```bash
cd agenthive
make kind-up            # 3-node cluster, Redis, hive StatefulSet, router → http://localhost:8080
make metrics-server     # once, for the autoscaler
make autoscale          # HPA: 3–8 hive pods on CPU
make visitors           # a crowd of visitors in the cluster; watch pods get added
make chaos              # optional: delete a random hive pod every 20 s
make kind-down          # delete the cluster when you're done
```

### Give the agents a real brain

By default agents talk with templates (free, instant, deterministic). To use a model:

```bash
BRAIN=claude ANTHROPIC_API_KEY=... python -m agenthive.router      # local
make -C agenthive claude                                            # kind (uses $ANTHROPIC_API_KEY)
```

The Claude brain uses `claude-opus-5-5` at low effort (set `CLAUDE_MODEL` to change it)
with server-side refusal fallback enabled. There is also `BRAIN=ollama` for a local
model (`agenthive/k8s/addons/ollama.yaml`). Only a share of agent small talk goes to
the model (`LLM_SHARE`, default 15%), plus every visitor chat, with at most
`LLM_CONCURRENCY` calls in flight per pod. Anything slow or failing falls back to
the templates.

## How it works

**The ring.** `agenthive/ring.py` wraps the load balancer's `ConsistentHashRing`
in SHA-256 mode with 4,096 slots and 48 virtual nodes per pod, and keys it by
agent ID. Pod names come from the StatefulSet (`hive-0`, `hive-1`, …), so a
recreated pod lands on exactly the same slots.

**Reconciling, not migrating.** After any membership change (and every 10 s as
a self-check) the router asks each live pod which agents it holds and compares
that with what the ring says (`agenthive/reconcile.py`). Each misplaced agent
gets the gentlest fix available:

1. **live hand-off** from the pod holding it (`/internal/export` → `/internal/import`);
2. **live hand-off from a pod that just left** but is still answering (a draining pod);
3. **restore from snapshot** when nobody has it (the pod crashed). Memories
   since the last snapshot are lost and counted.

Because the reconciler is idempotent, router restarts, crashed migrations and
duplicate copies all fix themselves on the next pass.

**Fencing.** Before giving an agent to a new pod, the router writes its owner
to Redis (`hive:owner:<id>`). Every tick, each pod checks the owners of its
agents and drops any it no longer owns, so two pods never run or snapshot the
same agent, even after a network split.

**Graceful shutdown in Kubernetes.** On scale-down the hive pod's `preStop`
hook calls `/internal/drain?wait=15`. The pod fails its readiness probe, saves
every agent, and waits while the router (which drops terminating pods from the
ring as soon as `deletionTimestamp` is set) pulls its agents off live. Only
then does Kubernetes send SIGTERM. Even a bare SIGTERM still flushes
snapshots, so only a hard kill loses memories.

**Requests during a move.** While a rebalance is running, routed requests wait,
and they retry if an agent is caught between pods. In a local stress test
(40 chats/s, one pod crashed, one added) no request failed. p95 latency rose to
about 0.5 s for the few seconds it took the crashed pod to leave the ring.

## The engine: the consistent hashing load balancer

AgentHive grew out of a consistent hashing load balancer, which lives in `lb/`
and still runs on its own. It is a Python/Flask balancer that spreads HTTP
requests over server replicas running as Docker containers, with a REST API to
add and remove replicas, a heartbeat monitor that replaces failed ones, and its
own dashboard.

How the ring works:

- The ring has a fixed number of **slots** (512 in the balancer, 4,096 in AgentHive).
- Each server is placed on the ring several times as **virtual nodes**, so
  its share is spread around the ring instead of sitting in one block.
- A key is hashed to a slot, and the owner is the first server found moving
  **clockwise** from that slot.
- Adding or removing a server only changes ownership of the arcs next to its
  virtual nodes. Every other key keeps its server.

The balancer hashes a random request ID, so it does not matter which replica
answers. AgentHive hashes a stable agent ID to a pod that holds real state,
which is where consistent hashing earns its keep.

The balancer's full guide covers running it with or without Docker, its
dashboard and API, failure recovery, and a load analysis comparing hash
functions: **[docs/load-balancer.md](docs/load-balancer.md)**.

## Project layout

```
agenthive/           AgentHive
  ring.py            the hash ring, keyed by agent ID (wraps lb/hash_ring.py)
  router.py          routing, reconciler, dashboard API and WebSocket
  hive.py            a hive pod: runs its agents, snapshots them to Redis
  reconcile.py       decides hand-off, restore or drop for each agent
  membership.py      pods as local processes, Docker containers or Kubernetes pods
  agent.py, town.py  the agents and the town they live in
  brains.py          how agents talk: templates, Claude or Ollama
  visitors.py        load generator
  static/            the dashboard
  k8s/               manifests for kind (StatefulSet, router, Redis, HPA, add-ons)
  tests/             cluster and unit tests
  Dockerfile, docker-compose.yml, Makefile, kind-config.yaml
lb/                  the consistent hashing load balancer (the engine)
  hash_ring.py       the consistent hash ring
  app.py             load balancer API + heartbeat monitor
  backends.py        start/stop replicas (Docker or local processes)
  dashboard.py       JSON endpoints for its dashboard
server/              the replica web server used by the load balancer
analysis/            hash function load experiments and charts
tests/               load balancer tests
docs/                screenshots and the load balancer guide
```

## API

| Method | Path | What it does |
|---|---|---|
| GET | `/` | dashboard |
| WS | `/ws` | dashboard feed: positions every 0.5 s, ring, events |
| GET | `/api/state` | pods, ring arcs, last rebalance, counters |
| POST | `/api/pods` | add a pod |
| DELETE | `/api/pods/{name}` | drain and remove a pod (on Kubernetes: scale down by one) |
| POST | `/api/pods/{name}/crash` | kill a pod with no warning |
| GET | `/api/agents` | every agent with its ring slot |
| POST | `/api/agents` | spawn agents `{"count": 10}` |
| GET | `/api/agents/{id}` | an agent's full state, from the pod that owns it |
| POST | `/api/agents/{id}/chat` | talk to an agent `{"visitor": "Sam", "text": "hi"}` |
| GET | `/metrics` | Prometheus: agents per pod, moves, ticks lost, route latency |

Hive pods expose `/healthz`, `/readyz`, `/internal/{agents,import,export,restore,drop,drain}`
and `/agents/{id}`, `/agents/{id}/message`, `/agents/{id}/chat`.

## Configuration

| Variable | Default | Used by |
|---|---|---|
| `MEMBERSHIP` | `local` | router: `local`, `docker` or `k8s` |
| `REDIS_URL` | `redis://localhost:6379/0` | both |
| `PORT` | `8080` router, `8000` hive | both |
| `INITIAL_PODS` | `3` | router (local and docker) |
| `SEED_AGENTS` | `48` | router: agents created on first start |
| `TICK_SECONDS` | `1.0` | hive |
| `SNAPSHOT_EVERY` | `10` | hive: ticks between snapshots (lower = less lost in a crash) |
| `THINK_MS` | `15` | hive: CPU spent per visitor chat, so the autoscaler has something to react to |
| `BRAIN` | `rules` | hive: `rules`, `claude`, `ollama` |

## Tests

```bash
python -m pytest
```

This runs all 53 tests: 18 for AgentHive and 35 for the load balancer. The
AgentHive cluster tests run a router and several hive pods in one process
(in-memory HTTP, fakeredis) and check that placement matches the ring, adding a
pod moves fewer agents than `hash % N` and loses nothing, crashed pods' agents
come back from snapshots, draining pods hand over live, restarted pods get their
agents back, fencing drops agents a pod no longer owns, and a restarted router
changes nothing. Nothing needs Docker, and the whole suite takes a few seconds.

## Ideas for next steps

- **A highly available router.** Run several routers with leader election (a
  Kubernetes `Lease`) for the reconciler. Every router can still route, since
  the ring is a pure function of the pod list.
- **Bounded loads.** Consistent hashing with bounded loads (as used by Vimeo
  and HAProxy) to cap the busiest pod when one agent gets very popular.
- **Grafana.** Plot `agenthive_agents_per_pod` and `agenthive_ticks_lost_total`
  next to the autoscaler's replica count.
- **Prefix-cache routing.** Route LLM calls by agent ID to model servers so each
  agent's persona prompt stays warm in one KV cache. This is the same idea,
  applied to GPU memory.
