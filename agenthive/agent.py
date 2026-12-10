"""An agent: its state (the "memory" a pod holds) and how it behaves each tick.

Everything here is plain data plus pure-ish functions, so it is easy to
serialize (for snapshots and hand-offs) and to test.
"""

import hashlib
import random
import time
from dataclasses import asdict, dataclass, field

from . import town

FIRST = ["Ada", "Bo", "Cleo", "Dev", "Esme", "Finn", "Gus", "Hana", "Iris", "Jun", "Kai", "Lena",
         "Milo", "Nia", "Omar", "Pia", "Quinn", "Rae", "Sol", "Tess", "Uma", "Vik", "Wren", "Xia",
         "Yuki", "Zed", "Ari", "Bea", "Cas", "Dara", "Eli", "Faye", "Gio", "Hugo", "Ines", "Jade"]
ROLES = [
    ("retired astronaut", "🚀", ["Mars soil", "zero-g cooking", "old mission logs"]),
    ("indie game dev", "🎮", ["roguelikes", "pixel art", "shader bugs"]),
    ("sourdough evangelist", "🍞", ["starter cultures", "hydration ratios", "crumb shots"]),
    ("amateur astronomer", "🔭", ["Saturn's rings", "light pollution", "comet season"]),
    ("jazz drummer", "🥁", ["odd time signatures", "brushes vs sticks", "late-night sets"]),
    ("ML researcher", "🧠", ["KV caches", "tiny models", "eval leaks"]),
    ("urban beekeeper", "🐝", ["queen bees", "rooftop hives", "honey prices"]),
    ("chess hustler", "♟️", ["the Sicilian", "blitz clocks", "park tables"]),
    ("street muralist", "🎨", ["spray caps", "color theory", "the plaza wall"]),
    ("marathon runner", "🏃", ["split times", "carb loading", "blisters"]),
    ("SRE on call", "📟", ["pager fatigue", "flaky alerts", "postmortems"]),
    ("mushroom forager", "🍄", ["chanterelles", "spore prints", "rainy mornings"]),
    ("cat cafe owner", "🐈", ["cat naps", "latte art", "adoption days"]),
    ("vinyl collector", "💿", ["first pressings", "needle wear", "B-sides"]),
    ("robotics student", "🤖", ["servo jitter", "line followers", "soldering burns"]),
    ("poet", "🪶", ["haiku", "rain sounds", "unfinished drafts"]),
]
TRAITS = ["curious", "chatty", "grumpy", "dreamy", "upbeat", "shy", "sarcastic", "earnest"]

MAX_MEMORIES = 40
MAX_HOMES = 20


@dataclass
class Agent:
    id: str
    name: str
    role: str
    emoji: str
    trait: str
    interests: list
    x: float
    y: float
    needs: dict
    goal: str = "plaza"
    target: list = field(default_factory=list)
    ticks: int = 0
    memories: list = field(default_factory=list)   # [{"tick", "t", "kind", "text"}]
    friends: dict = field(default_factory=dict)    # agent id -> {"name", "score", "last"}
    homes: list = field(default_factory=list)      # [{"pod", "how", "t", "tick"}]
    chat_cooldown: int = 0
    talking_to: str = ""

    # ---------- serialization ----------

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Agent":
        known = {f for f in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in data.items() if k in known})

    # ---------- derived ----------

    @property
    def persona(self) -> str:
        return f"a {self.trait} {self.role} who can't stop talking about {', '.join(self.interests)}"

    @property
    def mood(self) -> str:
        avg = sum(self.needs.values()) / len(self.needs)
        if avg > 75:
            return "thriving"
        if avg > 55:
            return "content"
        if avg > 35:
            return "meh"
        if min(self.needs.values()) < 10:
            return "frazzled"
        return "grumpy"

    @property
    def place(self):
        return town.place_at(self.x, self.y)

    def summary(self, pod: str) -> dict:
        """The small record each pod publishes every tick for the map."""
        return {"x": round(self.x, 2), "y": round(self.y, 2), "pod": pod, "mood": self.mood,
                "goal": self.goal, "tick": self.ticks, "talking": self.talking_to}

    # ---------- memory ----------

    def remember(self, kind: str, text: str) -> None:
        self.memories.append({"tick": self.ticks, "t": time.time(), "kind": kind, "text": text})
        del self.memories[:-MAX_MEMORIES]

    def moved_to(self, pod: str, how: str) -> None:
        self.homes.append({"pod": pod, "how": how, "t": time.time(), "tick": self.ticks})
        del self.homes[:-MAX_HOMES]

    def befriend(self, other_id: str, other_name: str, delta: int) -> int:
        f = self.friends.setdefault(other_id, {"name": other_name, "score": 0, "last": 0})
        f["score"] = max(-10, min(10, f["score"] + delta))
        f["last"] = self.ticks
        return f["score"]

    # ---------- behaviour ----------

    def step(self, rng: random.Random) -> list:
        """Advance one tick: decay needs, pick a goal, walk. Returns event strings."""
        events = []
        self.ticks += 1
        self.chat_cooldown = max(0, self.chat_cooldown - 1)
        if self.ticks % 3 == 0:
            self.talking_to = ""

        for need in self.needs:
            self.needs[need] = max(0.0, self.needs[need] - rng.uniform(0.2, 1.1))

        here = self.place
        if here:
            for need, amount in here.restores.items():
                self.needs[need] = max(0.0, min(100.0, self.needs[need] + amount))

        lowest = min(self.needs, key=self.needs.get)
        goal_place = town.PLACES_BY_ID[self.goal]
        satisfied = here is goal_place and all(
            self.needs[n] > 85 for n, amt in goal_place.restores.items() if amt > 0)
        if self.needs[lowest] < 45 and (satisfied or goal_place.restores.get(lowest, 0) <= 0):
            new_goal = town.best_place_for(lowest, rng)
            if new_goal.id != self.goal:
                self.goal = new_goal.id
                self.target = list(new_goal.random_spot(rng))
                events.append(f"{self.name} heads to the {new_goal.name} ({lowest} is low)")
        if not self.target:
            self.target = list(town.PLACES_BY_ID[self.goal].random_spot(rng))

        # Walk toward the target, wandering a little once inside the goal place.
        tx, ty = self.target
        dx, dy = tx - self.x, ty - self.y
        dist = (dx * dx + dy * dy) ** 0.5
        speed = 1.4
        if dist <= speed:
            self.x, self.y = tx, ty
            if here is not goal_place and town.place_at(tx, ty) is goal_place:
                self.remember("arrived", f"Arrived at the {goal_place.name}, {goal_place.blurb}.")
            self.target = list(goal_place.random_spot(rng)) if rng.random() < 0.25 else self.target
        else:
            self.x += dx / dist * speed
            self.y += dy / dist * speed
        return events

    def wants_to_chat(self, rng: random.Random) -> bool:
        return (self.chat_cooldown == 0 and self.place is not None
                and self.needs["social"] < 80 and rng.random() < 0.18)


def new_agent_id(name: str, rng: random.Random) -> str:
    return f"{name.lower()}-{rng.getrandbits(24):06x}"


def make_agent(rng: random.Random) -> Agent:
    name = rng.choice(FIRST)
    role, emoji, interests = rng.choice(ROLES)
    start = rng.choice(town.PLACES)
    x, y = start.random_spot(rng)
    agent = Agent(
        id=new_agent_id(name, rng), name=name, role=role, emoji=emoji,
        trait=rng.choice(TRAITS), interests=list(interests), x=x, y=y,
        needs={n: rng.uniform(40, 95) for n in town.NEEDS}, goal=start.id,
    )
    agent.remember("born", f"Moved to AgentHive. First stop: the {start.name}.")
    return agent


def stable_fraction(key: str) -> float:
    """A number in [0, 1) that is the same for a key on every pod (used to stagger snapshots)."""
    return int(hashlib.md5(key.encode()).hexdigest()[:8], 16) / 0x100000000
