"""What agents say. Three brains, picked with the BRAIN environment variable:

  rules   (default) templates built from the agent's persona and memories; free and instant
  claude  Claude through the Anthropic SDK; needs ANTHROPIC_API_KEY (or `ant auth login`)
  ollama  a local model through Ollama's HTTP API (OLLAMA_URL, OLLAMA_MODEL)

The LLM brains only handle a share of agent-to-agent small talk (LLM_SHARE,
default 0.15) plus every visitor chat, run at most LLM_CONCURRENCY calls at
once, and fall back to the rule brain on any error, so the town keeps moving
even when the model is slow or unreachable.
"""

import asyncio
import logging
import os
import random

import httpx

from .agent import Agent

log = logging.getLogger("hive.brain")


class RuleBrain:
    name = "rules"

    def __init__(self, rng: random.Random = None):
        self.rng = rng or random.Random()

    def _recent(self, agent: Agent, kinds=("chat", "heard", "visitor")) -> str:
        for m in reversed(agent.memories):
            if m["kind"] in kinds:
                return m["text"]
        return ""

    async def opener(self, agent: Agent, other_name: str, place: str, score: int) -> str:
        r = self.rng
        topic = r.choice(agent.interests)
        if score >= 3:
            lines = [f"{other_name}! Saved you a seat. Have you thought more about {topic}?",
                     f"My favourite person at the {place}. Okay, {topic}, go.",
                     f"{other_name}, I've been dying to tell you about {topic}."]
        elif score <= -3:
            lines = [f"Oh. {other_name}. Still wrong about {topic}, I assume?",
                     f"Let's keep this short, {other_name}."]
        else:
            lines = [f"Hi, I'm {agent.name}. Do you know anything about {topic}?",
                     f"Busy at the {place} today. I'm here thinking about {topic}.",
                     f"Hey {other_name}, quick question about {topic}...",
                     f"Hello! New theory about {topic}, want to hear it?"]
        if agent.mood in ("grumpy", "frazzled"):
            lines.append(f"Long day. Talk to me about anything but {topic}.")
        return r.choice(lines)

    async def reply(self, agent: Agent, from_name: str, text: str, place: str, score: int) -> str:
        r = self.rng
        mine = r.choice(agent.interests)
        if score <= -3 or agent.mood == "frazzled":
            return r.choice(["Mm-hm.", f"Not now, {from_name}.", "I'm going to pretend I didn't hear that."])
        options = [f"Ha, that reminds me of {mine}.",
                   f"Honestly, {from_name}, as a {agent.role} I have opinions.",
                   f"Wild. Did I ever tell you about {mine}?",
                   f"Totally. The {place} is the best spot for this conversation."]
        recent = self._recent(agent)
        if recent and r.random() < 0.3:
            options.append(f"Funny, earlier: \"{recent[:60]}\"")
        if agent.trait == "sarcastic":
            options.append("Fascinating. Truly. Tell me more. (Please don't.)")
        if agent.trait == "shy":
            options.append("Oh! Um. Yes. Same.")
        return r.choice(options)

    async def visitor(self, agent: Agent, visitor: str, text: str) -> str:
        r = self.rng
        friends = sorted(agent.friends.values(), key=lambda f: -f["score"])
        best = friends[0]["name"] if friends else None
        lines = [f"Hi {visitor}! I'm {agent.name}, {agent.persona}.",
                 f"I'm at the {agent.place.name if agent.place else 'edge of town'} right now, feeling {agent.mood}."]
        if best:
            lines.append(f"My closest friend here is {best}.")
        recent = self._recent(agent, ("chat", "heard", "arrived"))
        if recent:
            lines.append(f"Most recent thing I remember: {recent}")
        homes = len({h['pod'] for h in agent.homes})
        if homes > 1:
            lines.append(f"My memories have lived on {homes} different pods so far.")
        return " ".join(lines[:2] + r.sample(lines[2:], k=min(2, len(lines) - 2)))


class LLMBrain(RuleBrain):
    """Shared plumbing for model-backed brains: sampling, concurrency cap and fallback."""

    def __init__(self, rng=None):
        super().__init__(rng)
        self.share = float(os.environ.get("LLM_SHARE", "0.15"))
        self.sem = asyncio.Semaphore(int(os.environ.get("LLM_CONCURRENCY", "4")))
        self.calls = 0
        self.failures = 0

    def _system(self, agent: Agent) -> str:
        memories = "\n".join(f"- {m['text']}" for m in agent.memories[-8:])
        return (f"You are {agent.name}, {agent.persona}, living in a small simulated town called "
                f"AgentHive. You are feeling {agent.mood}. Recent memories:\n{memories}\n"
                "Reply in character with one or two short, casual sentences. No emoji, no quotes.")

    async def _complete(self, system: str, prompt: str) -> str:  # pragma: no cover - network
        raise NotImplementedError

    async def _try(self, system: str, prompt: str):
        if self.sem.locked():
            return None  # model is busy; let the rule brain answer instead of queueing
        async with self.sem:
            try:
                self.calls += 1
                text = await asyncio.wait_for(self._complete(system, prompt), timeout=20)
                return text.strip() or None
            except Exception as exc:  # any failure: fall back to rules
                self.failures += 1
                log.warning("%s brain failed, using rules: %s", self.name, exc)
                return None

    async def opener(self, agent, other_name, place, score):
        if self.rng.random() < self.share:
            text = await self._try(self._system(agent),
                                   f"You bump into {other_name} at the {place}. Say hi and start a conversation.")
            if text:
                return text
        return await super().opener(agent, other_name, place, score)

    async def reply(self, agent, from_name, text, place, score):
        if self.rng.random() < self.share:
            out = await self._try(self._system(agent), f"At the {place}, {from_name} says to you: {text}")
            if out:
                return out
        return await super().reply(agent, from_name, text, place, score)

    async def visitor(self, agent, visitor, text):
        out = await self._try(self._system(agent),
                              f"A visitor named {visitor} walks up and says: {text}")
        return out or await super().visitor(agent, visitor, text)


class ClaudeBrain(LLMBrain):
    name = "claude"

    def __init__(self, rng=None):
        super().__init__(rng)
        import anthropic  # imported lazily so the rule brain needs no extra packages

        self.client = anthropic.AsyncAnthropic()
        self.model = os.environ.get("CLAUDE_MODEL", "claude-opus-5-5")

    async def _complete(self, system: str, prompt: str) -> str:
        response = await self.client.beta.messages.create(
            model=self.model,
            max_tokens=2048,
            system=system,
            messages=[{"role": "user", "content": prompt}],
            # Small talk needs little reasoning: keep effort low for speed and cost.
            output_config={"effort": "low"},
            # If a request is declined, let the API retry it on a fallback model.
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
        )
        if response.stop_reason == "refusal":
            return ""
        return "".join(b.text for b in response.content if b.type == "text")


class OllamaBrain(LLMBrain):
    name = "ollama"

    def __init__(self, rng=None):
        super().__init__(rng)
        self.url = os.environ.get("OLLAMA_URL", "http://ollama:11434").rstrip("/")
        self.model = os.environ.get("OLLAMA_MODEL", "llama3.2:1b")
        self.http = httpx.AsyncClient(timeout=20)

    async def _complete(self, system: str, prompt: str) -> str:
        resp = await self.http.post(f"{self.url}/api/chat", json={
            "model": self.model, "stream": False,
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}],
        })
        resp.raise_for_status()
        return resp.json()["message"]["content"]


def make_brain(kind: str = None):
    kind = (kind or os.environ.get("BRAIN", "rules")).lower()
    if kind == "claude":
        return ClaudeBrain()
    if kind == "ollama":
        return OllamaBrain()
    return RuleBrain()
