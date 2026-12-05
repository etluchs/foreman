"""In-process worker for tests and dry runs. Echoes; asks a question if told to."""

from __future__ import annotations

import asyncio

from ..events import Kind, WorkerEvent
from .base import Worker


class FakeWorker(Worker):
    delay = 0.01

    async def start(self) -> None:
        self.session_id = f"fake-{self.name}"
        await self.send(self.spec.task)

    async def send(self, text: str) -> None:
        was_waiting = self.status == "waiting_reply"
        self.status = "running"
        asyncio.create_task(self._reply(text, was_waiting))

    async def _reply(self, text: str, answering: bool) -> None:
        await asyncio.sleep(self.delay)
        if self.status == "stopped":
            return
        if text.startswith("ASK:") and not answering:
            self.status = "waiting_reply"
            await self.emit(WorkerEvent(self.name, Kind.QUESTION, text[4:].strip()))
        else:
            self.status = "idle"
            prefix = "answered" if answering else "did"
            await self.emit(WorkerEvent(self.name, Kind.TURN_END, f"{prefix}: {text}"))

    async def stop(self) -> None:
        self.status = "stopped"
