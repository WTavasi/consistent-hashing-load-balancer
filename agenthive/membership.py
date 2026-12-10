"""Where hive pods come from. The router only needs four things from a provider:

  members()     the pods that are up and ready right now   {name: base_url}
  add()         start one more pod
  remove(name)  stop a pod gracefully (it drains first, so no memory is lost)
  crash(name)   kill a pod with no warning (its agents come back from snapshots)

Three providers:
  local   hive pods are child processes on this machine (no Docker needed)
  docker  hive pods are containers, started through the Docker socket
  k8s     hive pods belong to a StatefulSet; the router reads pods from the
          Kubernetes API and scales the StatefulSet
"""

import asyncio
import logging
import os
import re
import signal
import subprocess
import sys

import httpx

log = logging.getLogger("router.membership")

PREFIX = "hive-"


def ordinal(name: str) -> int:
    m = re.search(r"(\d+)$", name)
    return int(m.group(1)) if m else 0


def next_free_name(taken) -> str:
    """Lowest unused hive-N, the way a StatefulSet reuses names."""
    n = 0
    while f"{PREFIX}{n}" in taken:
        n += 1
    return f"{PREFIX}{n}"


class Provider:
    kind = "base"

    def __init__(self):
        self.http = httpx.AsyncClient(timeout=0.8)

    async def _ready(self, candidates: dict) -> dict:
        async def check(name, url):
            try:
                r = await self.http.get(f"{url}/readyz")
                return name, url, r.status_code == 200
            except httpx.HTTPError:
                return name, url, False

        results = await asyncio.gather(*(check(n, u) for n, u in candidates.items()))
        return {n: u for n, u, ok in results if ok}

    async def all_pods(self) -> dict:
        """Every pod that exists, ready or not: {name: status}. For the dashboard."""
        return {}

    async def members(self) -> dict:
        raise NotImplementedError

    async def add(self) -> str:
        raise NotImplementedError

    async def remove(self, name: str = None) -> str:
        raise NotImplementedError

    async def crash(self, name: str) -> None:
        raise NotImplementedError

    async def close(self) -> None:
        await self.http.aclose()


class LocalProvider(Provider):
    kind = "local"

    def __init__(self, router_url: str, base_port: int = 8100, env: dict = None):
        super().__init__()
        self.router_url = router_url
        self.base_port = base_port
        self.env = env or {}
        self.procs: dict = {}   # name -> Popen
        self.status: dict = {}  # name -> starting | draining | crashed

    def _url(self, name: str) -> str:
        return f"http://127.0.0.1:{self.base_port + ordinal(name)}"

    async def all_pods(self) -> dict:
        for name, proc in list(self.procs.items()):
            if proc.poll() is not None and self.status.get(name) != "crashed":
                self.procs.pop(name)
                self.status.pop(name, None)
        return {n: self.status.get(n, "running") for n in self.procs}

    async def members(self) -> dict:
        alive = {n: self._url(n) for n, p in self.procs.items() if p.poll() is None}
        ready = await self._ready(alive)
        for n in ready:
            if self.status.get(n) == "starting":
                self.status.pop(n)
        return ready

    async def add(self) -> str:
        name = next_free_name(self.procs)
        env = {**os.environ, **self.env, "POD_NAME": name, "PORT": str(self.base_port + ordinal(name)),
               "ROUTER_URL": self.router_url}
        self.procs[name] = subprocess.Popen([sys.executable, "-m", "agenthive.hive"], env=env)
        self.status[name] = "starting"
        log.info("started %s (pid %s)", name, self.procs[name].pid)
        return name

    def _pick(self, name):
        if name is None:
            live = [n for n, p in self.procs.items() if p.poll() is None and self.status.get(n) != "draining"]
            if not live:
                raise LookupError("no pods to remove")
            name = max(live, key=ordinal)
        if name not in self.procs:
            raise LookupError(f"no pod named {name}")
        return name

    async def remove(self, name: str = None) -> str:
        name = self._pick(name)
        self.status[name] = "draining"
        asyncio.create_task(self._drain_then_stop(name))
        return name

    async def _drain_then_stop(self, name: str) -> None:
        try:
            # Blocks until the router has moved every agent out (or 15 s pass).
            await httpx.AsyncClient(timeout=20).post(f"{self._url(name)}/internal/drain", params={"wait": 15})
        except httpx.HTTPError as exc:
            log.warning("drain of %s failed: %s", name, exc)
        proc = self.procs.get(name)
        if proc and proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            await asyncio.to_thread(proc.wait, 10)
        self.procs.pop(name, None)
        self.status.pop(name, None)

    async def crash(self, name: str) -> None:
        name = self._pick(name)
        self.procs[name].kill()
        self.status[name] = "crashed"
        # Like a pod that dies: it is gone for a moment, then its controller starts it again.
        asyncio.create_task(self._restart_later(name, delay=6))

    async def _restart_later(self, name: str, delay: float) -> None:
        await asyncio.sleep(delay)
        if self.status.get(name) == "crashed":
            self.procs.pop(name, None)
            self.status.pop(name, None)
            env = {**os.environ, **self.env, "POD_NAME": name, "PORT": str(self.base_port + ordinal(name)),
                   "ROUTER_URL": self.router_url}
            self.procs[name] = subprocess.Popen([sys.executable, "-m", "agenthive.hive"], env=env)
            self.status[name] = "starting"

    async def close(self) -> None:
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.terminate()
        for proc in self.procs.values():
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
        await super().close()


class DockerProvider(Provider):
    kind = "docker"
    LABEL = "agenthive.role"

    def __init__(self, image: str, network: str, router_url: str, env: dict = None):
        super().__init__()
        import docker

        self.client = docker.from_env()
        self.image = image
        self.network = network
        self.router_url = router_url
        self.env = env or {}

    def _containers(self):
        return self.client.containers.list(all=True, filters={"label": f"{self.LABEL}=hive"})

    async def all_pods(self) -> dict:
        cs = await asyncio.to_thread(self._containers)
        return {c.name: c.status for c in cs}

    async def members(self) -> dict:
        cs = await asyncio.to_thread(self._containers)
        return await self._ready({c.name: f"http://{c.name}:8000" for c in cs if c.status == "running"})

    def _run(self, name: str) -> None:
        self.client.containers.run(
            self.image, command=["python", "-m", "agenthive.hive"], name=name, hostname=name,
            detach=True, network=self.network, labels={self.LABEL: "hive"},
            restart_policy={"Name": "on-failure"},
            environment={**self.env, "POD_NAME": name, "ROUTER_URL": self.router_url,
                         "REDIS_URL": os.environ.get("REDIS_URL", "redis://redis:6379/0")})

    async def add(self) -> str:
        cs = await asyncio.to_thread(self._containers)
        name = next_free_name({c.name for c in cs})
        await asyncio.to_thread(self._run, name)
        return name

    async def remove(self, name: str = None) -> str:
        cs = {c.name: c for c in await asyncio.to_thread(self._containers) if c.status == "running"}
        name = name or max(cs, key=ordinal)
        asyncio.create_task(self._drain_then_stop(cs[name]))
        return name

    async def _drain_then_stop(self, container) -> None:
        try:
            await httpx.AsyncClient(timeout=20).post(f"http://{container.name}:8000/internal/drain",
                                                     params={"wait": 15})
        except httpx.HTTPError:
            pass
        await asyncio.to_thread(container.stop, timeout=10)
        await asyncio.to_thread(container.remove)

    async def crash(self, name: str) -> None:
        c = await asyncio.to_thread(self.client.containers.get, name)
        await asyncio.to_thread(c.kill)
        # Docker ignores the restart policy after a manual kill, so bring it back ourselves,
        # the way a StatefulSet controller would recreate the pod.
        asyncio.create_task(self._restart_later(c))

    async def _restart_later(self, container) -> None:
        await asyncio.sleep(6)
        try:
            await asyncio.to_thread(container.start)
        except Exception as exc:  # container may have been removed meanwhile
            log.info("restart of %s skipped: %s", container.name, exc)

    async def close(self) -> None:
        for c in await asyncio.to_thread(self._containers):
            await asyncio.to_thread(c.remove, force=True)
        await super().close()


class K8sProvider(Provider):
    kind = "k8s"

    def __init__(self, namespace: str, statefulset: str = "hive", selector: str = "app=hive", port: int = 8000):
        super().__init__()
        from kubernetes import client, config

        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.core = client.CoreV1Api()
        self.apps = client.AppsV1Api()
        self.namespace = namespace
        self.statefulset = statefulset
        self.selector = selector
        self.port = port

    def _pods(self):
        return self.core.list_namespaced_pod(self.namespace, label_selector=self.selector).items

    @staticmethod
    def _is_ready(pod) -> bool:
        if pod.metadata.deletion_timestamp is not None or not pod.status.pod_ip:
            return False  # terminating pods leave the ring at once; their preStop hook drains them
        return any(c.type == "Ready" and c.status == "True" for c in (pod.status.conditions or []))

    async def all_pods(self) -> dict:
        pods = await asyncio.to_thread(self._pods)
        out = {}
        for p in pods:
            if p.metadata.deletion_timestamp is not None:
                out[p.metadata.name] = "terminating"
            elif self._is_ready(p):
                out[p.metadata.name] = "running"
            else:
                out[p.metadata.name] = "starting"
        return out

    async def members(self) -> dict:
        pods = await asyncio.to_thread(self._pods)
        # The pod's own readiness probe already hit /readyz; trust Kubernetes here.
        return {p.metadata.name: f"http://{p.status.pod_ip}:{self.port}" for p in pods if self._is_ready(p)}

    async def _scale(self, delta: int) -> int:
        def go():
            scale = self.apps.read_namespaced_stateful_set_scale(self.statefulset, self.namespace)
            replicas = max(1, scale.spec.replicas + delta)
            self.apps.patch_namespaced_stateful_set_scale(
                self.statefulset, self.namespace, {"spec": {"replicas": replicas}})
            return replicas

        return await asyncio.to_thread(go)

    async def add(self) -> str:
        replicas = await self._scale(+1)
        return f"{self.statefulset}-{replicas - 1}"

    async def remove(self, name: str = None) -> str:
        # A StatefulSet always removes its highest ordinal, so `name` is ignored here.
        replicas = await self._scale(-1)
        return f"{self.statefulset}-{replicas}"

    async def crash(self, name: str) -> None:
        await asyncio.to_thread(self.core.delete_namespaced_pod, name, self.namespace,
                                grace_period_seconds=0)


def from_env(router_url: str) -> Provider:
    kind = os.environ.get("MEMBERSHIP", "local")
    passthrough = {k: os.environ[k] for k in ("BRAIN", "ANTHROPIC_API_KEY", "CLAUDE_MODEL", "OLLAMA_URL",
                                              "OLLAMA_MODEL", "LLM_SHARE", "THINK_MS", "REDIS_URL")
                   if k in os.environ}
    if kind == "k8s":
        return K8sProvider(namespace=os.environ.get("POD_NAMESPACE", "agenthive"))
    if kind == "docker":
        return DockerProvider(image=os.environ.get("HIVE_IMAGE", "agenthive:latest"),
                              network=os.environ.get("DOCKER_NETWORK", "agenthive"),
                              router_url=router_url, env=passthrough)
    return LocalProvider(router_url=router_url, base_port=int(os.environ.get("HIVE_BASE_PORT", "8100")),
                         env=passthrough)
