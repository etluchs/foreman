"""ManagedAgentWorker against a fake anthropic client (no network)."""

import asyncio
import queue
from types import SimpleNamespace as NS

from foreman import Fleet, Kind, WorkerSpec
from foreman.backends.cloud import ManagedAgentWorker


class FakeStream:
    def __init__(self, q):
        self.q = q

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def __iter__(self):
        while (ev := self.q.get()) is not None:
            yield ev


class FakeClient:
    """Scripted session: replies to each sent event via a queue the stream drains."""

    def __init__(self):
        self.q = queue.Queue()
        self.sent = []
        self.created = None
        self.archived = None
        self.n = 0
        sessions = NS(
            create=self._create,
            archive=lambda sid: setattr(self, "archived", sid),
            events=NS(send=self._send, stream=lambda sid: FakeStream(self.q), list=lambda sid: []),
        )
        self.beta = NS(sessions=sessions)

    def _id(self):
        self.n += 1
        return f"ev{self.n}"

    def _create(self, **kw):
        self.created = kw
        return NS(id="sesn_1")

    def _send(self, sid, events):
        for e in events:
            self.sent.append(e)
            if e["type"] == "user.interrupt":
                self.q.put(None)
                return
            text = e["content"][0]["text"]
            if text.startswith("ASK"):
                self.q.put(NS(type="agent.custom_tool_use", id=self._id(), name="ask_supervisor",
                              input={"question": "which db?"}))  # fmt: skip
                self.q.put(NS(type="session.status_idle", id=self._id(),
                              stop_reason=NS(type="requires_action", event_ids=["x"])))  # fmt: skip
                continue
            self.q.put(NS(type="agent.message", id=self._id(), content=[NS(type="text", text=f"did {text}")]))
            self.q.put(NS(type="session.status_idle", id=self._id(), stop_reason=NS(type="end_turn")))


def test_cloud_worker_question_then_answer():
    client = FakeClient()

    def factory(spec, emit):
        return ManagedAgentWorker(spec, emit, agent_id="agent_1", environment_id="env_1",
                                  github_token="ghp_x", client=client)  # fmt: skip

    async def go():
        fleet = Fleet({"cloud": factory})
        await fleet.spawn(WorkerSpec("c", "cloud", "ASK first", repo="https://github.com/o/r", branch="feat"))
        [ev] = await fleet.next_batch(timeout=2, debounce=0.05)
        assert (ev.kind, ev.text) == (Kind.QUESTION, "which db?")

        await fleet.send("c", "postgres")  # must be a custom_tool_result, not a new message
        await fleet.send("c", "now write tests")  # this one is a normal message
        batch = await fleet.next_batch(timeout=2, debounce=0.1)
        assert [e.kind for e in batch] == [Kind.TURN_END, Kind.TURN_END]
        assert batch[-1].text == "did now write tests"

        await fleet.shutdown()

    asyncio.run(go())

    assert client.created["resources"][0] == {
        "type": "github_repository",
        "url": "https://github.com/o/r",
        "authorization_token": "ghp_x",
        "checkout": {"type": "branch", "name": "feat"},
    }
    types = [e["type"] for e in client.sent]
    assert types == ["user.message", "user.custom_tool_result", "user.message", "user.interrupt"]
    assert client.sent[1]["custom_tool_use_id"] == "ev1"
    assert client.archived == "sesn_1"
