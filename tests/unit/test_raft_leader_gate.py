"""Only the elected leader may run the remediation pipeline."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest

from agent.models.incident import IncidentStatus
from agent.models.plan import Plan
from agent.observer.observer import ObservationsBundle
from agent.pipeline import orchestrator as orchestrator_module
from agent.pipeline.orchestrator import RemediationOrchestrator
from agent.raft.cluster import InProcessCluster
from agent.raft.fencing import FencingToken
from agent.raft.leadership import RaftLeadershipGate
from agent.storage.sqlite_store import SQLiteStore


class FixedGate:
    def __init__(self, leader: bool) -> None:
        self.leader = leader
        self.checks = 0

    def is_leader(self) -> bool:
        self.checks += 1
        return self.leader


class FlippingGate:
    """Follower for the first ``after`` checks, leader afterwards."""

    def __init__(self, after: int = 5) -> None:
        self.after = after
        self.checks = 0

    def is_leader(self) -> bool:
        self.checks += 1
        return self.checks > self.after


def _make_orchestrator(store: SQLiteStore, gate) -> RemediationOrchestrator:
    return RemediationOrchestrator(
        observer_docker_client=MagicMock(),
        observer_health_client=MagicMock(),
        store=store,
        planner_registry=MagicMock(),
        health_url="http://nginx/health",
        label_filters=[],
        leadership=gate,
    )


def test_follower_skips_the_observation_pass(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    gate = FixedGate(leader=False)
    orchestrator = _make_orchestrator(store, gate)

    bundle = ObservationsBundle(ts=datetime.now(UTC), observations=[])
    with patch.object(orchestrator_module, "observe_once", return_value=bundle) as observe:
        assert orchestrator.run_pass() == []

    observe.assert_not_called()
    assert store.list_observations() == []


def test_leader_runs_the_observation_pass(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    orchestrator = _make_orchestrator(store, FixedGate(leader=True))

    bundle = ObservationsBundle(ts=datetime.now(UTC), observations=[])
    with patch.object(orchestrator_module, "observe_once", return_value=bundle) as observe:
        assert orchestrator.run_pass() == []

    observe.assert_called_once()


def test_follower_does_not_process_ready_incidents(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    store.create_incident("APP_CRASH_LOOP", "boom", status=IncidentStatus.PLANNED)
    orchestrator = _make_orchestrator(store, FixedGate(leader=False))

    with patch.object(
        store, "list_incidents_by_statuses", wraps=store.list_incidents_by_statuses
    ) as list_incidents:
        assert orchestrator.process_ready_incidents() == []

    list_incidents.assert_not_called()


def test_polling_loop_pauses_on_follower_and_resumes_on_leadership(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    gate = FlippingGate(after=5)
    orchestrator = _make_orchestrator(store, gate)

    bundle = ObservationsBundle(ts=datetime.now(UTC), observations=[])
    stop_event = threading.Event()
    with patch.object(orchestrator_module, "observe_once", return_value=bundle) as observe:
        worker = threading.Thread(
            target=orchestrator.run_polling_loop, args=(stop_event, 0.005), daemon=True
        )
        worker.start()
        try:
            for _ in range(200):
                if observe.called:
                    break
                stop_event.wait(0.01)
        finally:
            stop_event.set()
            worker.join(timeout=5)

    assert observe.called
    assert gate.checks > gate.after


def test_planned_incident_execution_receives_the_fence(tmp_path):
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    incident = store.create_incident(
        "APP_CRASH_LOOP", "boom", status=IncidentStatus.PLANNED
    )
    fence = MagicMock()
    orchestrator = _make_orchestrator(store, FixedGate(leader=True))
    orchestrator.fence = fence
    plan = Plan(incident_id=incident.id, rationale="test", risk_level="low", steps=[])
    store.create_plan(plan)

    with patch.object(orchestrator_module, "execute_plan") as execute:
        execute.return_value = incident
        orchestrator.execute_planned_incident(incident)

    assert execute.call_args.kwargs["fence"] is fence


def test_raft_gate_delegates_to_the_node_lease():
    class FakeNode:
        def __init__(self) -> None:
            self.leader = False

        def is_leader(self) -> bool:
            return self.leader

    node = FakeNode()
    gate = RaftLeadershipGate(node=node)
    assert gate.is_leader() is False
    node.leader = True
    assert gate.is_leader() is True


def test_raft_gate_follows_cluster_leadership_handover():
    cluster = InProcessCluster(["n1", "n2", "n3"], autostart=True)
    try:
        assert cluster.pump_until(lambda: cluster.leader() is not None, timeout_s=5.0)
        leader = cluster.leader()
        assert leader is not None
        assert RaftLeadershipGate(node=leader).is_leader() is True
        assert (
            sum(1 for node in cluster.nodes.values() if RaftLeadershipGate(node).is_leader())
            == 1
        )

        first_id = leader.node_id
        cluster.crash(first_id)
        successor = cluster.wait_for_leader(exclude=[first_id], timeout_s=5.0)
        assert successor is not None
        assert RaftLeadershipGate(node=successor).is_leader() is True
        assert RaftLeadershipGate(node=leader).is_leader() is False
    finally:
        cluster.shutdown()


def test_fencing_token_type_is_usable_as_a_dict_key():
    tokens = {FencingToken(1, 1), FencingToken(1, 1), FencingToken(1, 2)}
    assert len(tokens) == 2


@pytest.mark.parametrize("size", [3, 5])
def test_only_one_gate_open_after_election(size):
    cluster = InProcessCluster([f"n{i + 1}" for i in range(size)], autostart=True)
    try:
        assert cluster.pump_until(lambda: cluster.leader() is not None, timeout_s=5.0)
        cluster.pump(0.05)
        open_gates = [n.node_id for n in cluster.nodes.values() if RaftLeadershipGate(n).is_leader()]
        assert len(open_gates) == 1
    finally:
        cluster.shutdown()
