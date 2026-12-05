"""Worker = a Claude Managed Agents session in Anthropic's cloud.

Mapping onto the worker interface:

  start()  -> sessions.create(agent, environment_id, resources=[github_repository])
              open the event stream, then send user.message(task)
  send()   -> if the agent is blocked on the `ask_supervisor` custom tool:
                 user.custom_tool_result (answers the question, session resumes)
              else:
                 user.message (starts / queues a turn)
  stop()   -> user.interrupt, then archive the session

Events from the stream:
  agent.message                         -> remember last text
  agent.custom_tool_use(ask_supervisor) -> WorkerEvent(QUESTION)
  session.status_idle(end_turn)         -> WorkerEvent(TURN_END, last text)
  session.status_idle(budget_reached)   -> WorkerEvent(ERROR)
  session.error                         -> WorkerEvent(ERROR)

The worker agent and environment are defined once with `ant apply`
(see cloud/worker-agent.md and cloud/environment.yaml); their IDs are
passed in here. All Managed Agents calls are beta
(`managed-agents-2026-04-01`; the SDK sets the header).

The anthropic SDK stream is synchronous, so it runs in a thread and hands
events back to the asyncio loop.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import Any

from ..events import Emit, Kind, WorkerEvent
from .base import Worker, WorkerSpec

log = logging.getLogger(__name__)

ASK_TOOL = "ask_supervisor"


class ManagedAgentWorker(Worker):
    def __init__(
        self,
        spec: WorkerSpec,
        emit: Emit,
        *,
        agent_id: str,
        environment_id: str,
        github_token: str | None = None,
        budget_usd_cents: int | None = None,
        client: Any = None,
    ):
        super().__init__(spec, emit)
        if client is None:
            import anthropic  # optional dependency

            client = anthropic.Anthropic()
        self.client = client
        self.agent_id = agent_id
        self.environment_id = environment_id
        self.github_token = github_token
        self.budget_usd_cents = budget_usd_cents
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()
        self._stopped = threading.Event()
        self._seen: set[str] = set()
        self._last_text = ""
        self._pending_question: str | None = None  # custom_tool_use event id

    # ---- lifecycle -------------------------------------------------------

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        kwargs: dict[str, Any] = {
            "agent": self._agent_ref(),
            "environment_id": self.environment_id,
            "title": f"foreman:{self.name}",
        }
        if self.spec.repo:
            res: dict[str, Any] = {"type": "github_repository", "url": self.spec.repo}
            if self.github_token:
                res["authorization_token"] = self.github_token
            if self.spec.branch:
                res["checkout"] = {"type": "branch", "name": self.spec.branch}
            kwargs["resources"] = [res]
        if self.budget_usd_cents:
            kwargs["budget"] = {
                "type": "limit",
                "max_list_cost": {"amount": str(self.budget_usd_cents), "currency": "USD"},
            }

        if self.spec.resume_session_id:
            self.session_id = self.spec.resume_session_id
        else:
            session = await asyncio.to_thread(self.client.beta.sessions.create, **kwargs)
            self.session_id = session.id

        self._thread = threading.Thread(target=self._stream_forever, name=f"ma:{self.name}", daemon=True)
        self._thread.start()
        # Docs: open the stream before sending, so no events are missed.
        await asyncio.to_thread(self._ready.wait, 30)
        await self.send(self.spec.task)

    def _agent_ref(self) -> Any:
        if not (self.spec.model or self.spec.system_prompt):
            return self.agent_id
        ref: dict[str, Any] = {"type": "agent_with_overrides", "id": self.agent_id}
        if self.spec.model:
            ref["model"] = {"id": self.spec.model}
        if self.spec.system_prompt:
            ref["system"] = self.spec.system_prompt
        return ref

    async def send(self, text: str) -> None:
        if self._pending_question:
            event = {
                "type": "user.custom_tool_result",
                "custom_tool_use_id": self._pending_question,
                "content": [{"type": "text", "text": text}],
            }
            self._pending_question = None
        else:
            event = {"type": "user.message", "content": [{"type": "text", "text": text}]}
        await asyncio.to_thread(self.client.beta.sessions.events.send, self.session_id, events=[event])
        self.status = "running"

    async def stop(self) -> None:
        if self.status == "stopped":
            return
        self.status = "stopped"
        self._stopped.set()
        if self.session_id:
            try:
                await asyncio.to_thread(
                    self.client.beta.sessions.events.send,
                    self.session_id,
                    events=[{"type": "user.interrupt"}],
                )
                await asyncio.to_thread(self.client.beta.sessions.archive, self.session_id)
            except Exception as e:  # best effort
                log.warning("stopping %s: %s", self.name, e)

    # ---- event stream (runs in a thread) ---------------------------------

    def _stream_forever(self) -> None:
        backoff = 1.0
        while not self._stopped.is_set():
            try:
                with self.client.beta.sessions.events.stream(self.session_id) as stream:
                    self._ready.set()
                    backoff = 1.0
                    for ev in stream:
                        self._handle(ev)
                        if self._stopped.is_set():
                            return
            except Exception as e:
                if self._stopped.is_set():
                    return
                log.warning("stream for %s dropped (%s); reconnecting in %.0fs", self.name, e, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 30)
                self._catch_up()

    def _catch_up(self) -> None:
        """After a reconnect, replay anything we missed (dedup by event id)."""
        try:
            for ev in self.client.beta.sessions.events.list(self.session_id):
                self._handle(ev)
        except Exception as e:
            log.warning("catch-up for %s failed: %s", self.name, e)

    def _handle(self, ev: Any) -> None:
        eid = getattr(ev, "id", None)
        if eid:
            if eid in self._seen:
                return
            self._seen.add(eid)

        t = ev.type
        if t == "agent.message":
            text = "".join(getattr(b, "text", "") for b in ev.content if getattr(b, "type", "") == "text")
            if text:
                self._last_text = text
        elif t == "agent.custom_tool_use" and ev.name == ASK_TOOL:
            self._pending_question = ev.id
            self.status = "waiting_reply"
            q = (ev.input or {}).get("question", "")
            self._emit(Kind.QUESTION, q)
        elif t == "session.status_idle":
            reason = getattr(getattr(ev, "stop_reason", None), "type", None)
            if reason == "end_turn":
                self.status = "idle"
                self._emit(Kind.TURN_END, self._last_text)
            elif reason == "budget_reached":
                self.status = "idle"
                self._emit(Kind.ERROR, "budget reached")
            # requires_action: already surfaced via agent.custom_tool_use
        elif t == "session.error":
            err = getattr(getattr(ev, "error", None), "message", None) or "unknown error"
            self._emit(Kind.ERROR, err)

    def _emit(self, kind: Kind, text: str) -> None:
        assert self._loop
        asyncio.run_coroutine_threadsafe(self.emit(WorkerEvent(self.name, kind, text)), self._loop)
