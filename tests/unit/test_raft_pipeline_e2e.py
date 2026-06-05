"""End-to-end: three replicas, one leader, exactly one remediation.

Each replica runs the real ``run_raft_loop`` (gRPC Raft node + gated pipeline)
against independent Raft stores.  The fake Docker client reports a broken nginx;
exactly one replica may observe it, plan, restart the container once and resolve
the incident — with a fencing token on every action.
"""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("grpc")

from agent.core.worker import run_raft_loop  # noqa: E402
from agent.models.incident import IncidentStatus  # noqa: E402
from agent.raft.grpc_transport import free_port  # noqa: E402
from agent.raft.runtime import RaftSettings  # noqa: E402
from agent.storage.sqlite_store import SQLiteStore  # noqa: E402
from agent.tools import allowlist  # noqa: E402


class FaultState:
    """Shared simulation state: the fault clears once remediation verifies."""

    def __init__(self) -> None:
        self.faulty = True
        self.restarts: list[str] = []
        self.lock = threading.Lock()


class FakeDockerClient:
    def __init__(self, state: FaultState) -> None:
        self.state = state

    def list_labeled_containers(self, label: str | list[str] = "sre.demo=true"):
        return [{"Id": "nginx-id"}]

    def inspect_container(self, container_id: str):
        with self.state.lock:
            faulty = self.state.faulty
        if not faulty:
            return {
                "Name": "/docker-incident-controller-nginx-1",
                "RestartCount": 0,
                "Config": {
                    "Image": "nginx:1.27-alpine",
                    "Labels": {"sre.demo.role": "nginx"},
                },
                "State": {
                    "Status": "running",
                    "Running": True,
                    "Restarting": False,
                    "ExitCode": 0,
                    "Error": "",
                    "StartedAt": "2026-05-16T00:00:00Z",
                    "FinishedAt": "0001-01-01T00:00:00Z",
                },
            }
        return {
            "Name": "/docker-incident-controller-nginx-1",
            "RestartCount": 4,
            "Config": {"Image": "nginx:1.27-alpine", "Labels": {"sre.demo.role": "nginx"}},
            "State": {
                "Status": "restarting",
                "Running": False,
                "Restarting": True,
                "ExitCode": 1,
                "Error": "",
                "StartedAt": "2026-05-16T00:00:00Z",
                "FinishedAt": "2026-05-16T00:00:01Z",
            },
        }

    def container_logs(self, container_id: str, tail: int = 100):
        with self.state.lock:
            faulty = self.state.faulty
        return 'nginx: [emerg] unknown directive "proxy_passs"' if faulty else ""


class FakeHealthClient:
    def __init__(self, state: FaultState) -> None:
        self.state = state

    def get(self, url: str, timeout_s: float = 2.0):
        with self.state.lock:
            faulty = self.state.faulty
        if faulty:
            return SimpleNamespace(ok=False, status_code=503, body=None, error=None)
        return SimpleNamespace(ok=True, status_code=200, body="ok", error=None)


def _install_fake_tools(monkeypatch, state: FaultState) -> None:
    def restart_container(name: str = "nginx", **_: object):
        with state.lock:
            state.restarts.append(name)
        return {"restarted": name}

    def verify_health_stable(**_: object):
        with state.lock:
            state.faulty = False
        return {"stable": True}

    monkeypatch.setattr(
        allowlist,
        "TOOL_REGISTRY",
        {
            "render_known_good_nginx_config": lambda **_: {"rendered": True},
            "nginx_configtest": lambda **_: {"passed": True},
            "atomic_replace": lambda **_: {"replaced": True},
            "restart_container": restart_container,
            "verify_health_stable": verify_health_stable,
            "write_runtime_flags": lambda **_: {"written": True},
            "noop": lambda **_: {"noop": True},
        },
    )


def _settings(node_id: str, ports: dict[str, int]) -> RaftSettings:
    peers = {peer: f"127.0.0.1:{port}" for peer, port in ports.items() if peer != node_id}
    return RaftSettings(
        node_id=node_id,
        peers=peers,
        bind_address=f"127.0.0.1:{ports[node_id]}",
        election_timeout_range_s=(0.08, 0.16),
        heartbeat_interval_s=0.02,
        rpc_timeout_s=0.5,
    )


def test_three_replicas_remediate_once_and_never_duplicate(tmp_path, monkeypatch):
    state = FaultState()
    _install_fake_tools(monkeypatch, state)

    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()

    ports = {f"agent-{index + 1}": free_port() for index in range(3)}
    stop_event = threading.Event()
    replicas = []
    workers = [
        threading.Thread(
            target=run_raft_loop,
            kwargs={
                "store": SQLiteStore(store.db_path),
                "stop_event": stop_event,
                "docker_client": FakeDockerClient(state),
                "health_client": FakeHealthClient(state),
                "poll_interval_s": 0.05,
                "health_url": "http://nginx/health",
                "on_ready": replicas.append,
                "settings": _settings(node_id, ports),
            },
            name=f"replica-{node_id}",
            daemon=True,
        )
        for node_id in ports
    ]

    try:
        for worker in workers:
            worker.start()

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            incidents = [replica.list_incidents() for replica in replicas]
            if len(incidents) == 3 and all(
                rows and rows[0].status is IncidentStatus.RESOLVED for rows in incidents
            ):
                break
            time.sleep(0.05)
    finally:
        stop_event.set()
        for worker in workers:
            worker.join(timeout=5.0)

    assert len(replicas) == 3
    incidents = replicas[0].list_incidents()
    assert all(replica.list_incidents() == incidents for replica in replicas)
    assert len(incidents) == 1, [incident.status.value for incident in incidents]
    incident = incidents[0]
    assert incident.type == "NGINX_CONFIG_ERROR"
    assert incident.status is IncidentStatus.RESOLVED

    # The container was restarted exactly once even though three agents ran.
    assert state.restarts == ["nginx"]

    actions = replicas[0].list_actions(incident_id=incident.id)
    assert all(replica.list_actions(incident.id) == actions for replica in replicas)
    assert len(actions) == 5
    tokens = [action.fencing_token for action in actions]
    assert all(token is not None for token in tokens)
    assert tokens == sorted(tokens)
    assert len(set(tokens)) == len(tokens)
    # All five actions were authorised by the same leader epoch.
    assert len({token[0] for token in tokens}) == 1
    assert store.get_fencing_watermark() == tokens[-1]
