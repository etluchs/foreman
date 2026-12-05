"""Backend-neutral worker interface.

A worker is one long-lived agent session. The supervisor only ever talks to
it through three verbs: start(task), send(text), stop(). Everything the worker
says comes back asynchronously through the `emit` callback as WorkerEvents.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Callable

from ..events import Emit


@dataclass
class WorkerSpec:
    name: str
    backend: str  # "devcontainer" | "cloud" | "fake" | ...
    task: str
    # devcontainer: path to a folder with .devcontainer/ (ideally its own git worktree)
    workspace: str | None = None
    # cloud: https://github.com/<owner>/<repo> to mount into the session
    repo: str | None = None
    branch: str | None = None
    model: str | None = None
    system_prompt: str | None = None
    resume_session_id: str | None = None
    extra: dict = field(default_factory=dict)


class Worker(ABC):
    def __init__(self, spec: WorkerSpec, emit: Emit):
        self.spec = spec
        self.emit = emit
        self.session_id: str | None = None
        self.status: str = "created"  # created | running | idle | waiting_reply | stopped | failed

    @property
    def name(self) -> str:
        return self.spec.name

    @abstractmethod
    async def start(self) -> None:
        """Provision the runtime and send spec.task as the first message."""

    @abstractmethod
    async def send(self, text: str) -> None:
        """Deliver a supervisor message.

        If the worker is blocked on a question, this answers it; otherwise it
        starts (or queues) a new user turn.
        """

    @abstractmethod
    async def stop(self) -> None:
        """Interrupt and release the runtime. Idempotent."""

    def describe(self) -> dict:
        return {
            "name": self.name,
            "backend": self.spec.backend,
            "status": self.status,
            "session_id": self.session_id,
            "target": self.spec.workspace or self.spec.repo,
        }


WorkerFactory = Callable[[WorkerSpec, Emit], Worker]
