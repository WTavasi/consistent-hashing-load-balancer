"""Redis keys shared by the router and the hive pods.

Redis is the safety net, not the source of truth while things are healthy:
the live memory of an agent is in the RAM of the pod that owns it. Pods write
snapshots every few ticks so a crashed pod's agents can be restored, minus
whatever they did since their last snapshot.
"""

import os

AGENTS = "hive:agents"            # set of every agent id
POSITIONS = "hive:pos"            # hash: agent id -> JSON summary (x, y, pod, mood, tick...)
EVENTS = "hive:events"            # pub/sub channel: pods -> router -> dashboard
ROSTER = "hive:roster"            # hash: agent id -> JSON {name, emoji, role}


def snapshot_key(agent_id: str) -> str:
    return f"hive:agent:{agent_id}"


def owner_key(agent_id: str) -> str:
    """Which pod is allowed to run this agent. Pods drop agents they no longer own (fencing)."""
    return f"hive:owner:{agent_id}"


def redis_url() -> str:
    return os.environ.get("REDIS_URL", "redis://localhost:6379/0")


def connect(url: str = None):
    import redis.asyncio as redis

    return redis.from_url(url or redis_url(), decode_responses=True)
