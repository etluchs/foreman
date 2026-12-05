import asyncio
import json

from foreman import Fleet, Kind, WorkerEvent
from foreman.backends.fake import FakeWorker
from foreman import supervisor
from foreman.supervisor import build_server, render_batch


def test_tools_drive_the_fleet():
    async def go():
        fleet = Fleet({"fake": FakeWorker})
        server, names = build_server(fleet)
        assert names == ["mcp__fleet__spawn_worker", "mcp__fleet__send",
                         "mcp__fleet__stop_worker", "mcp__fleet__list_workers"]  # fmt: skip
        tools = {t.name: t for t in _tools(fleet)}
        r = await tools["spawn_worker"].handler({"name": "a", "backend": "fake", "task": "x", "target": "/ws"})
        assert "started a" in r["content"][0]["text"]
        assert fleet.workers["a"].spec.workspace == "/ws"

        r = await tools["spawn_worker"].handler({"name": "a", "backend": "fake", "task": "x", "target": "/ws"})
        assert r.get("is_error")

        r = await tools["list_workers"].handler({})
        assert json.loads(r["content"][0]["text"])[0]["name"] == "a"

        r = await tools["send"].handler({"name": "nope", "text": "hi"})
        assert r.get("is_error")
        await fleet.shutdown()
        assert supervisor.DONE_MARKER in supervisor.SYSTEM_PROMPT

    asyncio.run(go())


def _tools(fleet):
    """Pull the SdkMcpTool objects back out of build_server's closure."""
    import claude_agent_sdk

    captured = []
    orig = claude_agent_sdk.create_sdk_mcp_server

    def spy(name, version="1.0.0", tools=None):
        captured.extend(tools or [])
        return orig(name, version, tools)

    claude_agent_sdk.create_sdk_mcp_server = spy
    try:
        build_server(fleet)
    finally:
        claude_agent_sdk.create_sdk_mcp_server = orig
    return captured


def test_render_batch():
    s = render_batch([WorkerEvent("a", Kind.QUESTION, "which db?"), WorkerEvent("b", Kind.TURN_END, "ok")])
    assert s == "[a · question]\nwhich db?\n\n[b · turn_end]\nok"
