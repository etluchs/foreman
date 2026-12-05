"""The supervisor: one Agent SDK session in streaming-input mode.

Its only tools operate the Fleet. Worker events are pushed into it as user
messages; while it is busy they queue up and are folded into its next turn.
"""

from __future__ import annotations

import asyncio
import json
import logging

from .backends.base import WorkerSpec
from .events import WorkerEvent
from .fleet import Fleet

log = logging.getLogger(__name__)

DONE_MARKER = "<<DONE>>"

SYSTEM_PROMPT = f"""\
You are the supervisor of a team of coding agents ("workers"). You do not
write code or run commands yourself; you plan, delegate, review and decide.

Tools:
- spawn_worker(name, backend, task, target): start a worker.
    backend "devcontainer": target = local workspace folder with a .devcontainer/
    backend "cloud":        target = https://github.com/<owner>/<repo> (optionally "#branch")
- send(name, text): message a worker. If the worker asked you a question, this is the answer.
- stop_worker(name), list_workers()

Messages that start with "[name · kind]" come from workers, not from the user:
- turn_end: the worker finished a turn; its last message follows.
- question: the worker is blocked until you send() an answer.
- error / exited: decide whether to retry, re-scope, or give up.

Rules:
- Give each worker a self-contained task, its own branch, and a definition of done.
  Ask them to end each turn with a short report: status, what changed, open questions.
- Answer questions promptly; workers are blocked meanwhile.
- Don't poll. After acting, end your turn; you'll be woken when something happens.
- When the overall goal is met (or impossible), stop all workers, write a short
  summary, and end with the line {DONE_MARKER}.
"""


def _text(s: str) -> dict:
    return {"content": [{"type": "text", "text": s}]}


def build_server(fleet: Fleet):
    from claude_agent_sdk import create_sdk_mcp_server, tool

    @tool("spawn_worker", "Start a new worker agent.", {
        "type": "object",
        "properties": {
            "name": {"type": "string", "description": "short unique id, e.g. 'api'"},
            "backend": {"type": "string", "enum": sorted(fleet.factories)},
            "task": {"type": "string"},
            "target": {"type": "string", "description": "workspace path (devcontainer) or GitHub URL[#branch] (cloud)"},
            "model": {"type": "string"},
        },
        "required": ["name", "backend", "task", "target"],
    })  # fmt: skip
    async def spawn_worker(a):
        target = a["target"]
        spec = WorkerSpec(name=a["name"], backend=a["backend"], task=a["task"], model=a.get("model"))
        if a["backend"] == "cloud":
            repo, _, branch = target.partition("#")
            spec.repo, spec.branch = repo, branch or None
        else:
            spec.workspace = target
        try:
            w = await fleet.spawn(spec)
        except Exception as e:
            return _text(f"spawn failed: {e}") | {"is_error": True}
        return _text(f"started {w.name} ({w.spec.backend})")

    @tool("send", "Send a message (or an answer to its question) to a worker.", {"name": str, "text": str})
    async def send(a):
        try:
            await fleet.send(a["name"], a["text"])
        except Exception as e:
            return _text(f"send failed: {e}") | {"is_error": True}
        return _text("sent")

    @tool("stop_worker", "Stop a worker and release its runtime.", {"name": str})
    async def stop_worker(a):
        try:
            await fleet.stop(a["name"])
        except Exception as e:
            return _text(f"stop failed: {e}") | {"is_error": True}
        return _text("stopped")

    @tool("list_workers", "List workers and their status.", {})
    async def list_workers(_a):
        return _text(json.dumps(fleet.describe(), indent=2))

    tools = [spawn_worker, send, stop_worker, list_workers]
    return create_sdk_mcp_server("fleet", tools=tools), [f"mcp__fleet__{t.name}" for t in tools]


def render_batch(batch: list[WorkerEvent]) -> str:
    return "\n\n".join(ev.render() for ev in batch)


async def run(
    goal: str,
    fleet: Fleet,
    *,
    model: str | None = None,
    idle_timeout: float = 600,
    max_wakeups: int = 200,
    on_text=print,
) -> str:
    from claude_agent_sdk import (
        AssistantMessage,
        ClaudeAgentOptions,
        ClaudeSDKClient,
        ResultMessage,
        TextBlock,
    )

    server, tool_names = build_server(fleet)
    options = ClaudeAgentOptions(
        system_prompt=SYSTEM_PROMPT,
        mcp_servers={"fleet": server},
        allowed_tools=tool_names,
        tools=[],  # no Bash/Edit/etc.: the supervisor only delegates
        model=model,
    )

    done = asyncio.Event()
    summary: list[str] = []

    async with ClaudeSDKClient(options) as sup:

        async def watch():
            async for m in sup.receive_messages():
                if isinstance(m, AssistantMessage):
                    for b in m.content:
                        if isinstance(b, TextBlock):
                            on_text(f"[supervisor] {b.text}")
                elif isinstance(m, ResultMessage):
                    if m.result and DONE_MARKER in m.result:
                        summary.append(m.result.replace(DONE_MARKER, "").strip())
                        done.set()

        watcher = asyncio.create_task(watch())
        await sup.query(goal)

        for _ in range(max_wakeups):
            batch_task = asyncio.create_task(fleet.next_batch(timeout=idle_timeout))
            done_task = asyncio.create_task(done.wait())
            await asyncio.wait({batch_task, done_task}, return_when=asyncio.FIRST_COMPLETED)
            if done.is_set():
                batch_task.cancel()
                break
            done_task.cancel()
            batch = batch_task.result()
            if batch:
                on_text(render_batch(batch))
                await sup.query(render_batch(batch))
            else:
                await sup.query(
                    f"[foreman] No worker events for {idle_timeout:.0f}s. "
                    f"Workers: {json.dumps(fleet.describe())}. Decide the next step, or finish with {DONE_MARKER}."
                )
        else:
            log.warning("max_wakeups reached; shutting down")

        await fleet.shutdown()
        watcher.cancel()
    return summary[0] if summary else ""
