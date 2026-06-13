"""Configuration and wiring tests for a replicated agent deployment."""

from __future__ import annotations

import time

import pytest

pytest.importorskip("grpc")

from agent.raft.env import raft_enabled  # noqa: E402
from agent.raft.fencing import NotLeaderError  # noqa: E402
from agent.raft.grpc_transport import free_port  # noqa: E402
from agent.raft.node import RaftState  # noqa: E402
from agent.raft.runtime import (  # noqa: E402
    RaftRuntime,
    RaftSettings,
    parse_peer_spec,
    settings_from_env,
)
from agent.storage.sqlite_store import SQLiteStore  # noqa: E402


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
def test_raft_is_disabled_without_configuration():
    assert raft_enabled({}) is False
    assert settings_from_env({}) is None


def test_peer_spec_parsing():
    assert parse_peer_spec("agent-2=agent-2:19001, agent-3=agent-3:19001") == {
        "agent-2": "agent-2:19001",
        "agent-3": "agent-3:19001",
    }
    assert parse_peer_spec("") == {}
    assert parse_peer_spec("agent-2:50051, agent-3:50051") == {
        "agent-2": "agent-2:50051",
        "agent-3": "agent-3:50051",
    }
    with pytest.raises(ValueError):
        parse_peer_spec("agent-2")
    with pytest.raises(ValueError):
        parse_peer_spec("agent-2=a:1,agent-2=b:2")


def test_settings_from_env_parses_cluster_configuration():
    settings = settings_from_env(
        {
            "RAFT_NODE_ID": "agent-1",
            "RAFT_PEERS": "agent-2=agent-2:19001,agent-3=agent-3:19001",
            "RAFT_BIND_ADDRESS": "0.0.0.0:19001",
            "RAFT_ELECTION_TIMEOUT_MIN_MS": "120",
            "RAFT_ELECTION_TIMEOUT_MAX_MS": "240",
            "RAFT_HEARTBEAT_INTERVAL_MS": "40",
        }
    )
    assert settings is not None
    assert settings.node_id == "agent-1"
    assert settings.peer_ids == ("agent-2", "agent-3")
    assert settings.quorum_size == 2
    assert settings.election_timeout_range_s == (0.12, 0.24)
    assert settings.heartbeat_interval_s == 0.04
    assert settings.leader_lease_s == 0.12


def test_settings_require_a_node_id_when_peers_are_configured():
    with pytest.raises(ValueError):
        settings_from_env({"RAFT_PEERS": "agent-2=agent-2:19001"})


def test_heartbeat_must_be_shorter_than_the_election_timeout():
    settings = RaftSettings(
        node_id="agent-1",
        peers={"agent-2": "agent-2:19001"},
        election_timeout_range_s=(0.05, 0.1),
        heartbeat_interval_s=0.2,
    )
    with pytest.raises(ValueError):
        settings.validate()


def test_settings_reject_self_reference():
    settings = RaftSettings(node_id="agent-1", peers={"agent-1": "agent-1:19001"})
    with pytest.raises(ValueError):
        settings.validate()


# ---------------------------------------------------------------------------
# Runtime wiring
# ---------------------------------------------------------------------------
def _settings(node_id: str, peers: dict[str, str], port: int) -> RaftSettings:
    return RaftSettings(
        node_id=node_id,
        peers=peers,
        bind_address=f"127.0.0.1:{port}",
        election_timeout_range_s=(0.05, 0.12),
        heartbeat_interval_s=0.01,
        rpc_timeout_s=0.5,
    )


def _wait(predicate, timeout_s: float = 8.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


@pytest.fixture
def runtimes(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    ports = {f"agent-{index + 1}": free_port() for index in range(3)}
    addresses = {
        node_id: f"127.0.0.1:{port}" for node_id, port in ports.items()
    }
    built = []
    for node_id, port in ports.items():
        peers = {peer: address for peer, address in addresses.items() if peer != node_id}
        built.append(RaftRuntime.build(_settings(node_id, peers, port), store))
    try:
        yield store, built
    finally:
        for runtime in built:
            runtime.close()


def test_three_replica_runtime_elects_exactly_one_pipeline_owner(runtimes):
    store, built = runtimes
    for runtime in built:
        runtime.node.start()

    assert _wait(lambda: sum(1 for runtime in built if runtime.gate.is_leader()) == 1)

    leaders = [runtime for runtime in built if runtime.gate.is_leader()]
    leader = leaders[0]
    assert leader.node.current_term >= 1
    assert store.get_fencing_watermark() is not None

    # Followers refuse to authorise remediation.
    for runtime in built:
        if runtime is leader:
            continue
        assert runtime.gate.is_leader() is False
        with pytest.raises(NotLeaderError):
            runtime.fence.authorize(incident_id="incident-1", tool="restart_container")


def test_leader_fence_persists_the_token_in_the_shared_store(runtimes):
    store, built = runtimes
    for runtime in built:
        runtime.node.start()
    assert _wait(lambda: sum(1 for runtime in built if runtime.gate.is_leader()) == 1)

    leader = next(runtime for runtime in built if runtime.gate.is_leader())
    token = leader.fence.authorize(incident_id="incident-1", tool="restart_container")

    assert token.term == leader.node.current_term
    assert store.get_fencing_watermark() == (token.term, token.index)

    # The authority is shared: a second replica observes the same watermark.
    follower = next(runtime for runtime in built if runtime is not leader)
    assert follower.authority.watermark() == token


def test_runtime_run_starts_and_stops_the_node(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    settings = _settings("agent-1", {}, free_port())
    runtime = RaftRuntime.build(settings, store)

    class DummyOrchestrator:
        def __init__(self) -> None:
            self.called = False

        def run_polling_loop(self, stop_event, poll_interval_s) -> None:
            self.called = True

    orchestrator = DummyOrchestrator()
    import threading

    runtime.run(orchestrator, threading.Event(), 0.1)

    assert orchestrator.called is True
    assert runtime.node.state is RaftState.STOPPED
