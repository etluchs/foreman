# foreman

A supervisor agent that orchestrates long-lived Claude worker agents. Workers run
**in local devcontainers** or **in Anthropic's cloud** (Claude Managed Agents).
The supervisor and its workers talk back and forth while the work is in progress.
It's a conversation, not a single fire-and-forget job.

> Status: sketch. Tests cover the routing and both wire protocols against fakes.
> A supervisor driving a live devcontainer worker (rootless podman) has been run end to end;
> the Managed Agents backend has not been run live yet.

```mermaid
flowchart LR
  subgraph host[Host]
    S["Supervisor<br/>Agent SDK session (streaming input)<br/>tools: spawn_worker · send · stop_worker · list_workers"]
    F["Fleet<br/>registry + inbox (batched)"]
    S -- tool calls --> F
    F -- worker events as user messages --> S
  end
  subgraph local[Devcontainers]
    D1["claude -p<br/>stream-json"]
    D2["claude -p<br/>stream-json"]
  end
  subgraph cloud[Anthropic cloud]
    M1["Managed Agents session<br/>+ GitHub repo mount"]
  end
  F <-- "stdin/stdout via devcontainer exec" --> D1 & D2
  F <-- "events.send / events.stream" --> M1
```

## Concepts

| | Devcontainer backend | Cloud backend (Managed Agents) |
|---|---|---|
| Runtime | `devcontainer up` + `devcontainer exec … claude -p --input-format stream-json --output-format stream-json` | `sessions.create(agent, environment_id, resources=[github_repository])` |
| Supervisor → worker | JSON user message on stdin | `user.message` event |
| Worker → supervisor (end of turn) | `result` line on stdout | `session.status_idle` with `end_turn` |
| Worker blocked on a question | *ends its turn with the question (see roadmap)* | `ask_supervisor` custom tool → `agent.custom_tool_use`; the answer is sent back as `user.custom_tool_result` |
| Code | worktree mounted in the container | repo cloned into `/workspace/<repo>` |
| Resume | `--resume <session_id>` | the session persists server-side; reconnect and catch up via `events.list` |

All workers implement the same interface (`backends/base.py`): `start()`, `send(text)`, `stop()`,
plus an `emit(WorkerEvent)` callback. Event kinds are `turn_end`, `question`, `error` and `exited`.

**Wake-up model:** the supervisor never polls. `Fleet.next_batch()` waits for the first worker event
and then debounces for 0.5 seconds. The whole batch goes to the supervisor as one user message. If
the supervisor is mid-turn, the SDK queues the message until its tool calls finish. When nothing
happens for `--idle-timeout` seconds, the supervisor gets a nudge that includes the fleet's status.
It finishes by emitting `<<DONE>>`.

## Layout

```
src/foreman/
  events.py                 WorkerEvent, Kind
  fleet.py                  registry, inbox, JSONL journal
  supervisor.py             Agent SDK session + fleet MCP tools
  cli.py                    `foreman run "goal"`
  backends/
    base.py                 Worker / WorkerSpec
    devcontainer.py         stream-json over devcontainer exec
    cloud.py                Claude Managed Agents
    fake.py                 in-process echo worker for tests
cloud/
  worker-agent.md           Managed Agents worker definition (incl. ask_supervisor tool)
  environment.yaml          cloud environment
examples/worker-devcontainer/.devcontainer/devcontainer.json
tests/                      fake claude CLI, fake Anthropic client
```

## Setup

```bash
pip install -e '.[cloud,dev]'
pytest
export ANTHROPIC_API_KEY=...
```

**Devcontainer workers:** install the [devcontainer CLI](https://github.com/devcontainers/cli)
(`npm i -g @devcontainers/cli`). Give each worker its own git worktree that contains a
`.devcontainer/`, for example by copying the one in `examples/worker-devcontainer`:

```bash
git -C ~/src/myrepo worktree add ../myrepo-api -b feat/api
```

The container is the sandbox, so workers run with `--permission-mode bypassPermissions`.
This needs a non-root `remoteUser`.

Workers in the container authenticate with `ANTHROPIC_API_KEY` or, on a Claude subscription,
with a long-lived token from `claude setup-token` (run it in a regular terminal, it is interactive):

```bash
export CLAUDE_CODE_OAUTH_TOKEN="$(cat ~/.config/foreman-token)"
```

Podman, or the CLI without a global install:

```bash
export FOREMAN_DOCKER_PATH=podman                              # passed as --docker-path
export FOREMAN_DEVCONTAINER_CLI="npx -y @devcontainers/cli"   # instead of `devcontainer`
```

Rootless podman works with the example config as is. It needs the kernel's `tun` module, so
after a kernel upgrade reboot before running workers.

**Cloud workers:** define the agent and environment once with the `ant` CLI, then export the IDs:

```bash
ant apply cloud/worker-agent.md cloud/environment.yaml   # IDs land in claude-lock.json
export FOREMAN_CLOUD_AGENT_ID=agent_...
export FOREMAN_CLOUD_ENVIRONMENT_ID=env_...
export FOREMAN_GITHUB_TOKEN=github_pat_...   # fine-grained, scoped to the target repos
export FOREMAN_CLOUD_BUDGET_CENTS=500        # optional per-session cap
```

## Run

```bash
foreman run "Add rate limiting to the API in ~/src/myrepo-api (devcontainer) and \
  update the docs site in https://github.com/me/docs#rate-limit-docs (cloud). \
  Keep the config key names consistent between both."
```

Every spawn, send and event is appended to `foreman-journal.jsonl`.

## Roadmap / open questions

- [ ] `ask_supervisor` for devcontainer workers. Option A: a stdio MCP server inside the container
      that blocks on a named pipe or unix socket. Option B: the host serves an HTTP MCP endpoint
      that the worker reaches via `host.docker.internal`.
- [ ] Persist the fleet (session IDs) and resume after a supervisor crash; replay the journal.
- [ ] Swap the in-process inbox for NATS or Redis Streams to run workers on several hosts or as AKS pods.
- [ ] Optional peer-to-peer messages (`send` from worker to worker, routed via the fleet).
- [ ] Per-worker cost and turn accounting (`ResultMessage.total_cost_usd`, Managed Agents budgets).
- [ ] An integrator step: the supervisor merges worker branches or opens PRs.
- [ ] Use Managed Agents' own multi-agent / outcomes features where they fit better than this loop.
