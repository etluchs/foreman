"""foreman: a supervisor agent that orchestrates worker agents in devcontainers
and in Anthropic's cloud (Claude Managed Agents)."""

from .backends.base import Worker, WorkerSpec
from .events import Kind, WorkerEvent
from .fleet import Fleet

__all__ = ["Fleet", "Kind", "Worker", "WorkerEvent", "WorkerSpec"]
