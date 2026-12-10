"""The town the agents live in: a grid with a handful of places.

Each place restores some needs. Agents walk to whichever place fixes the need
they are lowest on, which is enough to make the town look busy and to put
agents next to each other so they start conversations.
"""

import random
from dataclasses import dataclass, field

WIDTH = 64
HEIGHT = 40


@dataclass(frozen=True)
class Place:
    id: str
    name: str
    emoji: str
    x: int
    y: int
    w: int
    h: int
    restores: dict = field(default_factory=dict)  # need -> points per tick
    blurb: str = ""

    def contains(self, x: float, y: float) -> bool:
        return self.x <= x < self.x + self.w and self.y <= y < self.y + self.h

    def random_spot(self, rng: random.Random) -> tuple:
        return (self.x + 0.5 + rng.random() * (self.w - 1),
                self.y + 0.5 + rng.random() * (self.h - 1))

    def to_dict(self) -> dict:
        return {"id": self.id, "name": self.name, "emoji": self.emoji, "x": self.x, "y": self.y,
                "w": self.w, "h": self.h, "restores": self.restores, "blurb": self.blurb}


PLACES = [
    Place("cafe", "Byte Café", "☕", 4, 4, 12, 8, {"social": 6, "hunger": 4}, "oat lattes and gossip"),
    Place("library", "Library", "📚", 26, 3, 12, 9, {"curiosity": 7}, "quiet, mostly"),
    Place("lab", "Lab", "🧪", 48, 4, 12, 9, {"curiosity": 5, "energy": -1}, "where the GPUs hum"),
    Place("plaza", "Plaza", "⛲", 24, 16, 16, 9, {"social": 7}, "the middle of everything"),
    Place("market", "Market", "🛒", 4, 26, 13, 9, {"hunger": 8}, "fresh dumplings"),
    Place("park", "Park", "🌳", 47, 25, 13, 11, {"energy": 5, "social": 2}, "naps under the oak"),
    Place("homes", "Homes", "🏠", 25, 30, 14, 8, {"energy": 8}, "everyone sleeps here"),
]
PLACES_BY_ID = {p.id: p for p in PLACES}
NEEDS = ("energy", "hunger", "social", "curiosity")


def place_at(x: float, y: float):
    for p in PLACES:
        if p.contains(x, y):
            return p
    return None


def best_place_for(need: str, rng: random.Random) -> Place:
    options = [p for p in PLACES if p.restores.get(need, 0) > 0]
    options.sort(key=lambda p: -p.restores[need])
    # Usually the best place, sometimes the runner up, so crowds do not form in one spot.
    return options[0] if len(options) == 1 or rng.random() < 0.7 else options[1]
