from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Sequence
from threading import Event

from agent.core.logs import setup_logging
from agent.observer.docker_socket import build_docker_client
from agent.observer.health import UrllibHealthClient
from agent.observer.observer import DockerClient, HealthClient
from agent.storage.sqlite_store import SQLiteStore
from agent.pipeline.orchestrator import RemediationOrchestrator
from agent.raft.fencing import SQLiteFencingAuthority
from agent.raft.leadership import LeadershipGate, LocalFencingFence, RemediationFence
from agent.planner.registry import PlannerRegistry
from agent.planner.strategies.nginx import NginxConfigErrorPlanner
from agent.planner.strategies.app_crash import AppCrashLoopPlanner
from agent.planner.strategies.retry_aware import RetryAwarePlanner

logger = logging.getLogger("agent.worker")

DEFAULT_HEALTH_URL = "http://nginx/health"
DEFAULT_DOCKER_SOCKET_PATH = "/var/run/docker.sock"
DEFAULT_POLL_INTERVAL_S = 2.0
DEFAULT_SANDBOX_PROJECT = "docker-incident-controller"


def default_health_url() -> str:
    return os.environ.get("HEALTH_URL", DEFAULT_HEALTH_URL)

def default_poll_interval_s() -> float:
    return float(os.environ.get("AGENT_POLL_INTERVAL_S", DEFAULT_POLL_INTERVAL_S))

def default_label_filters() -> list[str]:
    project = os.environ.get("SANDBOX_PROJECT", DEFAULT_SANDBOX_PROJECT)
    return ["sre.demo=true", f"com.docker.compose.project={project}"]

def build_orchestrator(
    store: SQLiteStore,
    docker_client: DockerClient | None = None,
    health_client: HealthClient | None = None,
    health_url: str | None = None,
    *,
    leadership: LeadershipGate | None = None,
    fence: RemediationFence | None = None,
) -> RemediationOrchestrator:
    registry = PlannerRegistry()
    registry.register(RetryAwarePlanner(NginxConfigErrorPlanner()))
    registry.register(RetryAwarePlanner(AppCrashLoopPlanner()))

    return RemediationOrchestrator(
        observer_docker_client=docker_client or build_docker_client(),
        observer_health_client=health_client or UrllibHealthClient(),
        store=store,
        planner_registry=registry,
        health_url=health_url or default_health_url(),
        label_filters=default_label_filters(),
        leadership=leadership,
        # Even without a Raft cluster every action carries a fencing token, so
        # the executor path (and its audit trail) stays identical.
        fence=fence or LocalFencingFence(SQLiteFencingAuthority(store)),
    )

def recover_startup_state(store: SQLiteStore) -> None:
    recovered = store.mark_in_progress_needs_human()
    if recovered:
        logger.error(
            "Recovered %s incident(s) left IN_PROGRESS; marked NEEDS_HUMAN",
            recovered,
        )

def run_once(
    store: SQLiteStore,
    docker_client: DockerClient | None = None,
    health_client: HealthClient | None = None,
    *,
    health_url: str | None = None,
) -> dict[str, object]:
    store.initialize()
    recover_startup_state(store)
    
    orchestrator = build_orchestrator(store, docker_client, health_client, health_url)
    incidents = orchestrator.run_pass()
    
    return {
        "created_incidents": [
            {
                "id": incident.id,
                "type": incident.type,
                "status": incident.status.value,
                "summary": incident.summary,
            }
            for incident in incidents
        ],
        "created_count": len(incidents),
    }

def run_polling_loop(
    store: SQLiteStore,
    *,
    stop_event: Event | None = None,
    docker_client: DockerClient | None = None,
    health_client: HealthClient | None = None,
    poll_interval_s: float | None = None,
    health_url: str | None = None,
) -> None:
    store.initialize()
    recover_startup_state(store)
    
    orchestrator = build_orchestrator(store, docker_client, health_client, health_url)
    stop_event = stop_event or Event()
    poll_interval_s = poll_interval_s or default_poll_interval_s()
    
    orchestrator.run_polling_loop(stop_event, poll_interval_s)

def run_raft_loop(
    store: SQLiteStore,
    *,
    stop_event: Event | None = None,
    docker_client: DockerClient | None = None,
    health_client: HealthClient | None = None,
    poll_interval_s: float | None = None,
    health_url: str | None = None,
    settings: object | None = None,
) -> None:
    """Run the replication loop: a Raft node plus the leader-only pipeline.

    Requires ``RAFT_NODE_ID`` and ``RAFT_PEERS``; the agent server available on
    every replica answers API reads, but only the elected leader mutates
    incidents or executes remediation plans.
    """
    # Imported lazily so the optional gRPC dependency is only needed in raft mode.
    from agent.raft.runtime import RaftRuntime, RaftSettings, build_runtime_from_env

    if settings is not None:
        if not isinstance(settings, RaftSettings):
            raise TypeError("settings must be a RaftSettings instance")
        runtime = RaftRuntime.build(settings, store)
    else:
        runtime = build_runtime_from_env(store)
    if runtime is None:
        raise RuntimeError(
            "Raft mode requires RAFT_NODE_ID and RAFT_PEERS environment variables"
        )

    store.initialize()

    # In a replicated deployment every replica sees the same database, so
    # startup recovery must not run unconditionally: a follower booting would
    # otherwise mark the live leader's IN_PROGRESS incidents as NEEDS_HUMAN.
    # Instead it runs once whenever this node *becomes* leader, which is also
    # exactly when a previous leader's half-finished work becomes stale.
    def _recover_on_leadership(node, is_leader: bool, token) -> None:
        if is_leader:
            recover_startup_state(store)

    runtime.node.add_leadership_listener(_recover_on_leadership)

    orchestrator = build_orchestrator(
        store,
        docker_client,
        health_client,
        health_url,
        leadership=runtime.gate,
        fence=runtime.fence,
    )
    runtime.run(
        orchestrator,
        stop_event or Event(),
        poll_interval_s or default_poll_interval_s(),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Docker Incident Controller worker")
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one real observe/detect pass and exit.",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Run the polling worker loop (single-node).",
    )
    parser.add_argument(
        "--raft",
        action="store_true",
        help="Run the Raft-replicated loop; only the elected leader remediates.",
    )
    return parser

def main(argv: Sequence[str] | None = None) -> int:
    setup_logging()
    parser = build_parser()
    args = parser.parse_args(argv)

    if sum(bool(flag) for flag in (args.once, args.loop, args.raft)) != 1:
        parser.error("choose exactly one of --once, --loop or --raft")

    if args.once:
        result = run_once(SQLiteStore.from_env())
        print(json.dumps(result, sort_keys=True))
        return 0

    if args.raft:
        from agent.raft.env import raft_enabled

        if not raft_enabled():
            parser.error("--raft requires RAFT_NODE_ID and RAFT_PEERS")
        run_raft_loop(SQLiteStore.from_env())
        return 0

    run_polling_loop(SQLiteStore.from_env())
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
