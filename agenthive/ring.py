"""The hash ring AgentHive routes with.

This is the same ConsistentHashRing the original load balancer uses
(lb/hash_ring.py), switched to SHA-256 and given more slots and virtual nodes,
and keyed by agent ID instead of a random request number. Keying by a stable
ID is what makes consistent hashing worth it: the same agent always lands on
the same pod, so that pod can keep the agent's memory in RAM.
"""

import hashlib

from lb.hash_ring import ConsistentHashRing

SLOTS = 4096
VNODES = 48


def _digest(key: str) -> int:
    return int(hashlib.sha256(key.encode()).hexdigest(), 16)


class AgentRing:
    def __init__(self, slots: int = SLOTS, vnodes: int = VNODES):
        self.slots = slots
        self.vnodes = vnodes
        self._ring = ConsistentHashRing(num_slots=slots, replicas=vnodes, mode="sha256")
        self.version = 0  # bumped on every change, so the dashboard knows to redraw

    @property
    def nodes(self) -> list:
        return sorted(self._ring.servers)

    def __len__(self) -> int:
        return len(self._ring)

    def __contains__(self, node: str) -> bool:
        return node in self._ring

    def add(self, node: str) -> None:
        self._ring.add_server(node)
        self.version += 1

    def remove(self, node: str) -> None:
        self._ring.remove_server(node)
        self.version += 1

    def owner(self, key: str) -> str:
        return self._ring.get_server(key)

    def slot_of(self, key: str) -> int:
        return self._ring.slot_for(key)

    def vnode_slots(self) -> list:
        """[(slot, node)] for every virtual node on the ring."""
        return [(slot, node) for slot, node in enumerate(self._ring.slot_owners()) if node]

    def arcs(self) -> list:
        """The ring as [start, end, node] runs: every slot in a run is served by node.

        A slot is served by the first virtual node found clockwise from it,
        so we walk the ring backwards and carry the most recent owner along.
        """
        owners = self._ring.slot_owners()
        if not any(owners):
            return []
        served = [None] * self.slots
        current = None
        for step in range(2 * self.slots):  # two laps so the wrap-around is filled in
            i = (self.slots - 1 - step) % self.slots
            if owners[i]:
                current = owners[i]
            if step >= self.slots or served[i] is None:
                served[i] = current
        runs = []
        start = 0
        for i in range(1, self.slots + 1):
            if i == self.slots or served[i] != served[start]:
                runs.append([start, i - 1, served[start]])
                start = i
        return runs


def modulo_owner(key: str, nodes: list) -> str:
    """What naive `hash(key) % N` placement would pick. Used only for comparison."""
    nodes = sorted(nodes)
    return nodes[_digest(key) % len(nodes)]


def count_moves(keys, before, after) -> int:
    return sum(1 for k in keys if before(k) != after(k))
