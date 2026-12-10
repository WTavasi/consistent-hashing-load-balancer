"""Load generator: a crowd of visitors chatting with agents through the router.

Each visitor has a few favourite agents and keeps coming back to them, the
way real users keep talking to the same assistant or the same game room.
Because traffic is keyed by agent id, the ring sends each favourite to the
same pod every time. Enough visitors and the pods' CPU climbs, which is what
the Kubernetes HorizontalPodAutoscaler watches.

Run it:  python -m agenthive.visitors --router http://localhost:8080 --rps 30
"""

import argparse
import asyncio
import random
import time
from collections import Counter

import httpx

LINES = ["hey, how's your day going?", "what are you working on?", "who's your best friend here?",
         "seen anything interesting lately?", "where are you headed?", "tell me something you remember",
         "do you like living in AgentHive?", "any gossip from the café?"]
NAMES = ["Sam", "Robin", "Alex", "Jo", "Kit", "Max", "Noa", "Ren", "Ivy", "Lou", "Mae", "Taj"]


async def run(router: str, rps: float, visitors: int, duration: float) -> None:
    async with httpx.AsyncClient(base_url=router, timeout=10) as http:
        agents = list((await http.get("/api/agents")).json()["agents"])
        if not agents:
            raise SystemExit("no agents yet: is the router running and seeded?")
        rng = random.Random()
        crowd = [(f"{rng.choice(NAMES)}-{i}", rng.sample(agents, k=min(3, len(agents)))) for i in range(visitors)]
        served = Counter()
        latencies = []
        errors = 0
        started = time.monotonic()
        last_report = started

        async def one(visitor, favourites):
            nonlocal errors
            agent = rng.choice(favourites)
            t0 = time.perf_counter()
            try:
                r = await http.post(f"/api/agents/{agent}/chat",
                                    json={"visitor": visitor, "text": rng.choice(LINES), "quiet": True})
                r.raise_for_status()
                served[r.json()["pod"]] += 1
                latencies.append(time.perf_counter() - t0)
            except httpx.HTTPError:
                errors += 1

        tasks = set()
        while duration <= 0 or time.monotonic() - started < duration:
            visitor, favourites = rng.choice(crowd)
            task = asyncio.create_task(one(visitor, favourites))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            await asyncio.sleep(rng.expovariate(rps))
            if time.monotonic() - last_report >= 5:
                last_report = time.monotonic()
                lat = sorted(latencies[-500:]) or [0]
                p50, p95 = lat[len(lat) // 2], lat[int(len(lat) * 0.95)]
                split = ", ".join(f"{pod} {n}" for pod, n in sorted(served.items()))
                print(f"[{last_report - started:5.0f}s] chats={sum(served.values())} errors={errors} "
                      f"p50={p50 * 1000:.0f}ms p95={p95 * 1000:.0f}ms | answered by: {split}", flush=True)
        await asyncio.gather(*tasks, return_exceptions=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--router", default="http://localhost:8080")
    ap.add_argument("--rps", type=float, default=20, help="chats per second")
    ap.add_argument("--visitors", type=int, default=200, help="distinct visitors in the crowd")
    ap.add_argument("--duration", type=float, default=0, help="seconds to run (0 = forever)")
    args = ap.parse_args()
    asyncio.run(run(args.router, args.rps, args.visitors, args.duration))


if __name__ == "__main__":
    main()
