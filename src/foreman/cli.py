"""foreman run "goal" — start a supervisor with the configured backends."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import shlex

from .backends.base import WorkerFactory
from .fleet import Fleet


def default_factories() -> dict[str, WorkerFactory]:
    from .backends.devcontainer import DevcontainerWorker

    dc_cli = os.environ.get("FOREMAN_DEVCONTAINER_CLI")  # e.g. "npx -y @devcontainers/cli"
    docker_path = os.environ.get("FOREMAN_DOCKER_PATH")  # e.g. "podman"
    factories: dict[str, WorkerFactory] = {
        "devcontainer": lambda spec, emit: DevcontainerWorker(
            spec,
            emit,
            devcontainer_cli=shlex.split(dc_cli) if dc_cli else None,
            docker_path=docker_path,
        ),
    }
    agent_id = os.environ.get("FOREMAN_CLOUD_AGENT_ID")
    env_id = os.environ.get("FOREMAN_CLOUD_ENVIRONMENT_ID")
    if agent_id and env_id:
        from .backends.cloud import ManagedAgentWorker

        budget = os.environ.get("FOREMAN_CLOUD_BUDGET_CENTS")
        factories["cloud"] = lambda spec, emit: ManagedAgentWorker(
            spec,
            emit,
            agent_id=agent_id,
            environment_id=env_id,
            github_token=os.environ.get("FOREMAN_GITHUB_TOKEN"),
            budget_usd_cents=int(budget) if budget else None,
        )
    if os.environ.get("FOREMAN_FAKE"):
        from .backends.fake import FakeWorker

        factories["fake"] = FakeWorker
    return factories


def main() -> None:
    p = argparse.ArgumentParser(prog="foreman")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run a supervisor on a goal")
    r.add_argument("goal")
    r.add_argument("--model", default=os.environ.get("FOREMAN_SUPERVISOR_MODEL"))
    r.add_argument("--idle-timeout", type=float, default=600)
    r.add_argument("--journal", default="foreman-journal.jsonl")
    r.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO)
    from . import supervisor

    fleet = Fleet(default_factories(), log_path=args.journal)
    summary = asyncio.run(supervisor.run(args.goal, fleet, model=args.model, idle_timeout=args.idle_timeout))
    print("\n=== summary ===\n" + summary)


if __name__ == "__main__":
    main()
