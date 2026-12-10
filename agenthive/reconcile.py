"""Work out which agents have to move after the ring changes.

The router asks every live pod which agents it holds, then compares that with
where the ring says each agent should live. This is idempotent: running it
twice does nothing the second time, so the router runs it after every
membership change and also every few seconds as a self-check.
"""

from collections import defaultdict
from dataclasses import dataclass, field


@dataclass
class Plan:
    handoffs: dict = field(default_factory=lambda: defaultdict(list))  # (src, dst) -> [ids]  live move
    restores: dict = field(default_factory=lambda: defaultdict(list))  # dst -> [ids]  from snapshot
    drops: dict = field(default_factory=lambda: defaultdict(list))     # pod -> [ids]  stray copies
    settled: int = 0                                                    # already in the right place

    @property
    def moved(self) -> int:
        return sum(map(len, self.handoffs.values())) + sum(map(len, self.restores.values()))

    @property
    def empty(self) -> bool:
        return not (self.handoffs or self.restores or self.drops)


def plan(agent_ids, owner, holdings: dict) -> Plan:
    """
    agent_ids  every agent that exists
    owner      function: agent id -> pod the ring picks
    holdings   pod -> set of agent ids that pod currently has in memory (live pods only)
    """
    holders = defaultdict(list)
    for pod in sorted(holdings):
        for agent_id in holdings[pod]:
            holders[agent_id].append(pod)

    result = Plan()
    for agent_id in sorted(agent_ids):
        want = owner(agent_id)
        have = holders.get(agent_id, [])
        if want in have:
            result.settled += 1
            extra = [p for p in have if p != want]
        elif have:
            result.handoffs[(have[0], want)].append(agent_id)
            extra = have[1:]
        else:
            result.restores[want].append(agent_id)
            extra = []
        for pod in extra:
            result.drops[pod].append(agent_id)

    # Agents a pod holds that no longer exist at all.
    known = set(agent_ids)
    for agent_id, pods in holders.items():
        if agent_id not in known:
            for pod in pods:
                result.drops[pod].append(agent_id)
    return result
