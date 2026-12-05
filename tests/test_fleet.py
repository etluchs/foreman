import asyncio
import sys
from pathlib import Path

from foreman import Fleet, Kind, WorkerSpec
from foreman.backends.devcontainer import DevcontainerWorker
from foreman.backends.fake import FakeWorker

FAKE_CLAUDE = Path(__file__).with_name("fake_claude.py")


def test_fake_roundtrip_and_question_routing():
    async def go():
        fleet = Fleet({"fake": FakeWorker})
        await fleet.spawn(WorkerSpec("a", "fake", "build api"))
        await fleet.spawn(WorkerSpec("b", "fake", "ASK: which db?"))
        batch = await fleet.next_batch(timeout=2, debounce=0.1)
        kinds = {(e.worker, e.kind) for e in batch}
        assert kinds == {("a", Kind.TURN_END), ("b", Kind.QUESTION)}
        assert fleet.workers["b"].status == "waiting_reply"

        await fleet.send("b", "postgres")
        [ev] = await fleet.next_batch(timeout=2, debounce=0.05)
        assert (ev.worker, ev.kind, ev.text) == ("b", Kind.TURN_END, "answered: postgres")
        await fleet.shutdown()
        assert all(w.status == "stopped" for w in fleet.workers.values())

    asyncio.run(go())


def test_next_batch_timeout_returns_empty():
    async def go():
        assert await Fleet({}).next_batch(timeout=0.05) == []

    asyncio.run(go())


def test_devcontainer_worker_speaks_stream_json(tmp_path):
    """Exercises the real pipe protocol with a fake `claude` binary."""

    async def go():
        def factory(spec, emit):
            # prefix replaces `devcontainer exec --workspace-folder X`; the claude
            # args that follow are ignored by the fake script.
            return DevcontainerWorker(spec, emit, command_prefix=[sys.executable, str(FAKE_CLAUDE), "--"])

        fleet = Fleet({"devcontainer": factory}, log_path=tmp_path / "j.jsonl")
        w = await fleet.spawn(WorkerSpec("dc", "devcontainer", "hello", workspace=str(tmp_path)))
        [ev] = await fleet.next_batch(timeout=5, debounce=0.05)
        assert ev.kind == Kind.TURN_END and ev.text == "echo: hello"
        assert w.session_id == "sess-123"

        await fleet.send("dc", "please FAIL")
        [ev] = await fleet.next_batch(timeout=5, debounce=0.05)
        assert ev.kind == Kind.ERROR

        await fleet.stop("dc")
        assert w.proc.returncode == 0
        assert (tmp_path / "j.jsonl").read_text().count('"what": "event"') == 2

    asyncio.run(go())


def test_devcontainer_cli_and_docker_path():
    async def noop(_ev):
        pass

    spec = WorkerSpec("p", "devcontainer", "t", workspace="/ws")
    assert DevcontainerWorker(spec, noop)._dc("exec") == ["devcontainer", "exec", "--workspace-folder", "/ws"]
    w = DevcontainerWorker(spec, noop, devcontainer_cli=["npx", "-y", "@devcontainers/cli"], docker_path="podman")
    assert w._dc("up") == [
        "npx", "-y", "@devcontainers/cli", "up", "--docker-path", "podman", "--workspace-folder", "/ws",
    ]  # fmt: skip
