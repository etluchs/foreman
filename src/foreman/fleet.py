"""Registry of workers + the single inbox the supervisor reads from."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path

from .backends.base import Worker, WorkerFactory, WorkerSpec
from .events import WorkerEvent

log = logging.getLogger(__name__)


class Fleet:
    def __init__(self, factories: dict[str, WorkerFactory], *, log_path: str | Path | None = None):
        self.factories = factories
        self.workers: dict[str, Worker] = {}
        self.inbox: asyncio.Queue[WorkerEvent] = asyncio.Queue()
        self.log_path = Path(log_path) if log_path else None

    async def emit(self, ev: WorkerEvent) -> None:
        self._journal("event", worker=ev.worker, kind=ev.kind.value, text=ev.text)
        await self.inbox.put(ev)

    async def spawn(self, spec: WorkerSpec) -> Worker:
        if spec.name in self.workers and self.workers[spec.name].status not in ("stopped", "failed"):
            raise ValueError(f"worker {spec.name!r} already exists")
        factory = self.factories.get(spec.backend)
        if not factory:
            raise ValueError(f"unknown backend {spec.backend!r}; have {sorted(self.factories)}")
        w = factory(spec, self.emit)
        self.workers[spec.name] = w
        await w.start()
        self._journal("spawn", **w.describe())
        return w

    async def send(self, name: str, text: str) -> None:
        w = self._get(name)
        self._journal("send", worker=name, text=text)
        await w.send(text)

    async def stop(self, name: str) -> None:
        await self._get(name).stop()
        self._journal("stop", worker=name)

    async def shutdown(self) -> None:
        await asyncio.gather(*(w.stop() for w in self.workers.values()), return_exceptions=True)

    def describe(self) -> list[dict]:
        return [w.describe() for w in self.workers.values()]

    def alive(self) -> list[Worker]:
        return [w for w in self.workers.values() if w.status not in ("stopped", "failed")]

    async def next_batch(self, *, timeout: float | None = None, debounce: float = 0.5) -> list[WorkerEvent]:
        """Wait for at least one event, then collect whatever else arrives within
        `debounce` seconds, so the supervisor wakes once per burst, not per event.
        Returns [] on timeout."""
        try:
            first = await asyncio.wait_for(self.inbox.get(), timeout)
        except asyncio.TimeoutError:
            return []
        batch = [first]
        deadline = time.monotonic() + debounce
        while (left := deadline - time.monotonic()) > 0:
            try:
                batch.append(await asyncio.wait_for(self.inbox.get(), left))
            except asyncio.TimeoutError:
                break
        return batch

    def _get(self, name: str) -> Worker:
        try:
            return self.workers[name]
        except KeyError:
            raise ValueError(f"no worker named {name!r}") from None

    def _journal(self, what: str, **data) -> None:
        if not self.log_path:
            return
        with self.log_path.open("a") as f:
            f.write(json.dumps({"ts": time.time(), "what": what, **data}) + "\n")
