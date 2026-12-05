"""Worker = `claude -p` in stream-json mode, running inside a devcontainer.

The supervisor holds stdin/stdout of `devcontainer exec ... claude` and
speaks the Claude Code stream-json protocol over it:

  stdin  <- {"type":"user","message":{"role":"user","content":"..."}}\n
  stdout -> {"type":"system","subtype":"init","session_id":...}
            {"type":"assistant",...} ...
            {"type":"result","result":"...","is_error":false,...}   # end of turn

No network listener in the container, no extra infra. Each `result` line is
one WorkerEvent for the supervisor.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import deque

from ..events import Emit, Kind, WorkerEvent
from .base import Worker, WorkerSpec

log = logging.getLogger(__name__)

STREAM_LIMIT = 16 * 1024 * 1024  # stream-json lines can be large


class DevcontainerWorker(Worker):
    def __init__(
        self,
        spec: WorkerSpec,
        emit: Emit,
        *,
        bring_up: bool = True,
        # The container is the sandbox, so the worker runs without prompts.
        # Run as the non-root container user; Claude Code refuses to skip
        # permissions as root.
        permission_mode: str = "bypassPermissions",
        # How to invoke the devcontainer CLI, e.g. ["npx", "-y", "@devcontainers/cli"].
        devcontainer_cli: list[str] | None = None,
        # Container engine binary passed as --docker-path, e.g. "podman". None = CLI default (docker).
        docker_path: str | None = None,
        command_prefix: list[str] | None = None,
    ):
        super().__init__(spec, emit)
        if not spec.workspace:
            raise ValueError("devcontainer worker needs spec.workspace")
        self.bring_up = bring_up
        self.permission_mode = permission_mode
        self.devcontainer_cli = devcontainer_cli or ["devcontainer"]
        self.docker_path = docker_path
        # Override for tests or for plain `docker exec <ctr>` instead of the devcontainer CLI.
        self.command_prefix = command_prefix
        self.proc: asyncio.subprocess.Process | None = None
        self._reader: asyncio.Task | None = None
        self._stderr_tail: deque[str] = deque(maxlen=20)
        self._last_text = ""

    def _claude_cmd(self) -> list[str]:
        cmd = [
            "claude", "-p",
            "--input-format", "stream-json",
            "--output-format", "stream-json",
            "--verbose",
            "--permission-mode", self.permission_mode,
        ]  # fmt: skip
        if self.spec.model:
            cmd += ["--model", self.spec.model]
        if self.spec.system_prompt:
            cmd += ["--append-system-prompt", self.spec.system_prompt]
        if self.spec.resume_session_id:
            cmd += ["--resume", self.spec.resume_session_id]
        return cmd

    def _dc(self, subcommand: str) -> list[str]:
        """`devcontainer <subcommand> [--docker-path X] --workspace-folder <ws>`"""
        cmd = [*self.devcontainer_cli, subcommand]
        if self.docker_path:
            cmd += ["--docker-path", self.docker_path]
        return cmd + ["--workspace-folder", self.spec.workspace]

    async def start(self) -> None:
        ws = self.spec.workspace
        if self.command_prefix is None and self.bring_up:
            up = await asyncio.create_subprocess_exec(
                *self._dc("up"),
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            )  # fmt: skip
            out, _ = await up.communicate()
            if up.returncode != 0:
                self.status = "failed"
                raise RuntimeError(f"devcontainer up failed for {ws}:\n{out.decode()[-2000:]}")

        prefix = self.command_prefix or self._dc("exec")
        self.proc = await asyncio.create_subprocess_exec(
            *prefix, *self._claude_cmd(),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=STREAM_LIMIT,
        )  # fmt: skip
        self._reader = asyncio.create_task(self._pump(), name=f"pump:{self.name}")
        asyncio.create_task(self._drain_stderr(), name=f"stderr:{self.name}")
        await self.send(self.spec.task)

    async def send(self, text: str) -> None:
        if not self.proc or not self.proc.stdin or self.proc.returncode is not None:
            raise RuntimeError(f"worker {self.name} is not running")
        msg = {"type": "user", "message": {"role": "user", "content": text}}
        self.proc.stdin.write((json.dumps(msg) + "\n").encode())
        await self.proc.stdin.drain()
        # A message sent mid-turn is queued by Claude Code and folded into the turn.
        self.status = "running"

    async def _pump(self) -> None:
        assert self.proc and self.proc.stdout
        async for raw in self.proc.stdout:
            try:
                ev = json.loads(raw)
            except json.JSONDecodeError:
                continue
            t = ev.get("type")
            if t == "system" and ev.get("subtype") == "init":
                self.session_id = ev.get("session_id")
            elif t == "assistant":
                text = _text_of(ev.get("message", {}))
                if text:
                    self._last_text = text
            elif t == "result":
                self.status = "idle"
                err = bool(ev.get("is_error"))
                text = ev.get("result") or self._last_text or ev.get("subtype", "")
                await self.emit(WorkerEvent(self.name, Kind.ERROR if err else Kind.TURN_END, text))
        rc = await self.proc.wait()
        if self.status != "stopped":
            self.status = "failed" if rc else "stopped"
            tail = "\n".join(self._stderr_tail)
            await self.emit(WorkerEvent(self.name, Kind.EXITED, f"exit code {rc}\n{tail}".strip()))

    async def _drain_stderr(self) -> None:
        assert self.proc and self.proc.stderr
        async for line in self.proc.stderr:
            self._stderr_tail.append(line.decode(errors="replace").rstrip())

    async def stop(self) -> None:
        if self.status == "stopped":
            return
        self.status = "stopped"
        if self.proc and self.proc.returncode is None:
            if self.proc.stdin:
                self.proc.stdin.close()  # EOF ends a stream-json session cleanly
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=10)
            except asyncio.TimeoutError:
                self.proc.terminate()
                await self.proc.wait()
        if self._reader:
            await asyncio.gather(self._reader, return_exceptions=True)


def _text_of(message: dict) -> str:
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text")
    return ""
