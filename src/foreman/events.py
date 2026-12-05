"""Events that flow from workers to the supervisor."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Awaitable, Callable


class Kind(str, Enum):
    TURN_END = "turn_end"  # worker finished a turn; text = its final message
    QUESTION = "question"  # worker is blocked on ask_supervisor; reply via send()
    ERROR = "error"  # turn or session failed
    EXITED = "exited"  # worker process/session is gone


@dataclass
class WorkerEvent:
    worker: str
    kind: Kind
    text: str = ""
    ts: float = field(default_factory=time.time)

    def render(self, max_chars: int = 4000) -> str:
        body = self.text if len(self.text) <= max_chars else self.text[:max_chars] + " …[truncated]"
        return f"[{self.worker} · {self.kind.value}]\n{body}".rstrip()


Emit = Callable[[WorkerEvent], Awaitable[None]]
