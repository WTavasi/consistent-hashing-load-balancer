# AgentHive

**A town of AI agents whose memories live in the RAM of whichever pod the
consistent hash ring picks.** Add pods, drain them, crash them, or let
Kubernetes autoscale them, and watch which agents have to move, how they get
there, and what they forget along the way.

AgentHive is built on the consistent hash ring from the parent project
(`lb/hash_ring.py`). The original load balancer hashed a *random* request ID,
so nothing ever stayed in the same place. AgentHive hashes a *stable* key, the
agent's ID, and the pod that owns that key holds real state. That is the case
consistent hashing exists for.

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

## Where this pattern shows up in real systems

| System | Stable key | State held on the node |
|---|---|---|
| LLM serving (vLLM, SGLang, llm-d routers) | conversation / prompt prefix | KV cache on the GPU |
| Multiplayer games, Discord, Figma | room / document ID | live room and connections |
| CDNs and caches (memcached, Varnish) | URL | cached bytes |
| API gateways | API key | rate-limit counters |
| Dynamo, Cassandra, Riak | partition key | the data itself |
| **AgentHive** | **agent ID** | **the agent's memories, mood, friendships** |

## What you can do

- **Watch the town.** Agents walk between the café, library, lab, park and
  more, and start conversations when they are near each other. Each dot is
  colored by the pod holding that agent's memory. A dashed line means the
  conversation crossed pods: the message went through the router, which used
  the ring to find the listener.
- **Read an agent's mind.** Click a dot to see its memories, friends, needs,
  and its *homes*: every pod it has lived on and how it got there (`born`,
  `handoff`, `restored`). Talk to it. The reply comes from whichever pod owns
  it.
- **Add a pod.** About 1/N of the agents move to it, handed over live. The
  *Last rebalance* panel compares this with what naive `hash(id) % N` would
  have moved (usually most of them).
- **Drain a pod.** A graceful exit. The pod stops accepting agents, the router
  moves each one to its new owner over HTTP, and nothing is forgotten.
- **Crash a pod.** No warning. Its agents turn grey on the map, then reappear
  on their new owners, restored from their last Redis snapshot, missing a few
  seconds of memories. They notice ("The last 7 ticks of my life are a blur").
  When the pod comes back under the same name, it takes the same slots on the
  ring and its old agents return to it.
- **Autoscale.** Turn on the HPA and start the visitor crowd. CPU rises, pods
  are added, the ring changes, and agents move while traffic keeps flowing.

## Run it

### 1. Local processes (fastest, no containers)

Needs Python 3.11+ and a Redis on `localhost:6379` (`brew install redis && redis-server`,
or `make -C agenthive redis` to run one in Docker).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r agenthive/requirements.txt
python -m agenthive.router          # starts 3 hive pods as child processes
```

Open http://localhost:8080. In a second terminal, add some visitor load:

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
model (`k8s/addons/ollama.yaml`). Only a share of agent small talk goes to the model
(`LLM_SHARE`, default 15%), plus every visitor chat, with at most `LLM_CONCURRENCY`
calls in flight per pod. Anything slow or failing falls back to the templates.

## How it works

**The ring.** `agenthive/ring.py` wraps the original `ConsistentHashRing` in
SHA-256 mode with 4,096 slots and 48 virtual nodes per pod, and keys it by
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
agents and drops any it no longer owns. This way two pods never run, or
snapshot, the same agent, even after a network split.

**Graceful shutdown in Kubernetes.** On scale-down the hive pod's `preStop`
hook calls `/internal/drain?wait=15`. The pod fails its readiness probe, saves
every agent, and waits while the router (which drops terminating pods from the
ring as soon as `deletionTimestamp` is set) pulls its agents off live. Only
then does Kubernetes send SIGTERM. Even a bare SIGTERM still flushes
snapshots, so only a hard kill loses memories.

**Requests during a move.** While a rebalance is running, routed requests wait,
and they retry if an agent is caught between pods. In the local stress test
(40 chats/s, one pod crashed, one added) no request failed. p95 latency rose to
about 0.5 s for the few seconds it took the crashed pod to leave the ring.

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
| `THINK_MS` | `15` | hive: CPU spent per visitor chat, so the HPA has something to react to |
| `BRAIN` | `rules` | hive: `rules`, `claude`, `ollama` |

## Tests

```bash
python -m pytest agenthive/tests -q
```

The cluster tests run a router and several hive pods in one process (in-memory
HTTP, fakeredis) and check: placement matches the ring, adding a pod moves
fewer agents than `hash % N` and loses nothing, crashed pods' agents come back
from snapshots, draining pods hand over live, restarted pods get their agents
back, fencing drops agents a pod no longer owns, and a restarted router changes
nothing.

## Ideas for next steps

- **A highly available router.** Run several routers with leader election (a
  Kubernetes `Lease`) for the reconciler. Every router can still route, since
  the ring is a pure function of the pod list.
- **Bounded loads.** Consistent hashing with bounded loads (as used by Vimeo
  and HAProxy) to cap the busiest pod when one agent gets very popular.
- **Grafana.** Plot `agenthive_agents_per_pod` and `agenthive_ticks_lost_total`
  next to the HPA's replica count.
- **Prefix-cache routing.** Route LLM calls by agent ID to model servers so each
  agent's persona prompt stays warm in one KV cache. This is the same idea,
  applied to GPU memory.
