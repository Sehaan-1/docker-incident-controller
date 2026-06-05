"""Fencing-token tests: monotonicity, persistence and executor integration.

The scenario these tests protect: a leader is partitioned, a new leader takes
over and starts remediating, and the old leader *must not* execute a duplicate
restart.  The fencing token is what makes that impossible.
"""

from __future__ import annotations

import pytest

from agent.executor.runner import execute_plan
from agent.models.incident import IncidentStatus
from agent.models.plan import Plan, PlanStep
from agent.raft.cluster import InProcessCluster
from agent.raft.fencing import (
    FencingToken,
    InMemoryFencingAuthority,
    NotLeaderError,
    SQLiteFencingAuthority,
    StaleFencingToken,
)
from agent.raft.leadership import (
    LocalFencingFence,
    RaftRemediationFence,
    leadership_listener,
)
from agent.raft.node import RaftState
from agent.storage.sqlite_store import SQLiteStore
from agent.tools import allowlist


@pytest.fixture
def store(tmp_path) -> SQLiteStore:
    store = SQLiteStore(tmp_path / "incidents.sqlite3")
    store.initialize()
    return store


@pytest.fixture
def cluster():
    # Background tickers keep the leader's heartbeat/lease fresh between the
    # file-system operations of a remediation (a manual pump would not).
    cluster = InProcessCluster(["n1", "n2", "n3"], autostart=True)
    yield cluster
    cluster.shutdown()


def _leader(cluster: InProcessCluster):
    leader = cluster.wait_for_leader(timeout_s=5.0)
    assert leader is not None
    return leader


def _planned_incident(store: SQLiteStore, steps: int = 2):
    incident = store.create_incident(
        "APP_CRASH_LOOP",
        "App container is crash-looping.",
        status=IncidentStatus.PLANNED,
    )
    plan = Plan(
        incident_id=incident.id,
        rationale="unit test",
        risk_level="low",
        steps=[PlanStep(tool="fake_restart", params={"attempt": i}) for i in range(steps)],
    )
    plan_record = store.create_plan(plan)
    return incident, plan, plan_record


# ---------------------------------------------------------------------------
# Token semantics
# ---------------------------------------------------------------------------
def test_fencing_tokens_order_by_term_then_index():
    assert FencingToken(term=1, index=9) < FencingToken(term=2, index=0)
    assert FencingToken(term=2, index=0) < FencingToken(term=2, index=1)
    assert max(FencingToken(1, 1), FencingToken(2, 0)) == FencingToken(2, 0)


def test_fencing_token_requires_non_negative_components():
    with pytest.raises(ValueError):
        FencingToken(term=-1, index=0)


def test_fencing_token_dict_roundtrip():
    token = FencingToken(term=4, index=11)
    assert token.as_dict() == {"term": 4, "index": 11}
    assert FencingToken.from_dict(token.as_dict()) == token


# ---------------------------------------------------------------------------
# Authorities
# ---------------------------------------------------------------------------
def test_in_memory_authority_rejects_stale_tokens():
    authority = InMemoryFencingAuthority()
    authority.acquire(FencingToken(term=2, index=3), action_id="a-1")
    authority.acquire(FencingToken(term=2, index=3), action_id="a-2")  # idempotent

    with pytest.raises(StaleFencingToken):
        authority.acquire(FencingToken(term=2, index=2))
    with pytest.raises(StaleFencingToken):
        authority.acquire(FencingToken(term=1, index=99))

    authority.acquire(FencingToken(term=3, index=0))
    assert authority.watermark() == FencingToken(3, 0)


def test_sqlite_authority_is_atomic_and_shared_between_replicas(store):
    replica_a = SQLiteFencingAuthority(store)
    replica_b = SQLiteFencingAuthority(SQLiteStore(store.db_path))

    replica_a.acquire(FencingToken(term=5, index=10))
    assert replica_b.watermark() == FencingToken(5, 10)

    with pytest.raises(StaleFencingToken):
        replica_b.acquire(FencingToken(term=5, index=9))

    replica_b.acquire(FencingToken(term=6, index=2))
    assert replica_a.watermark() == FencingToken(6, 2)


def test_store_persists_the_action_fencing_token(store):
    incident = store.create_incident("APP_CRASH_LOOP", "boom", status=IncidentStatus.PLANNED)
    action = store.record_action_started(
        incident_id=incident.id,
        step_index=0,
        tool="restart_container",
        params_json={},
        fencing_term=7,
        fencing_index=42,
    )
    reloaded = store.list_actions(incident_id=incident.id)[0]
    assert reloaded.fencing_token == (7, 42)
    assert action.fencing_token == (7, 42)


# ---------------------------------------------------------------------------
# Executor integration
# ---------------------------------------------------------------------------
def test_executor_attaches_increasing_tokens_to_every_action(monkeypatch, store, cluster):
    leader = _leader(cluster)
    calls: list[int] = []

    def fake_restart(attempt: int):
        calls.append(attempt)
        return {"restarted": True, "attempt": attempt}

    monkeypatch.setattr(allowlist, "TOOL_REGISTRY", {"fake_restart": fake_restart})

    incident, plan, plan_record = _planned_incident(store, steps=2)
    fence = RaftRemediationFence(node=leader, authority=SQLiteFencingAuthority(store))

    result = execute_plan(store, incident, plan_record.id, plan, fence=fence)

    assert result.status is IncidentStatus.RESOLVED
    assert calls == [0, 1]
    actions = store.list_actions(incident_id=incident.id)
    tokens = [action.fencing_token for action in actions]
    assert all(token is not None for token in tokens)
    assert tokens == sorted(tokens)
    assert len(set(tokens)) == 2
    assert all(token[0] == leader.current_term for token in tokens)
    # The action intents are replicated, not just held in memory.
    assert store.get_fencing_watermark() == tokens[-1]


def test_zombie_leader_cannot_execute_a_duplicate_restart(monkeypatch, store, cluster):
    """The core safety property: a stale ex-leader is fenced out."""
    leader = _leader(cluster)
    authority = SQLiteFencingAuthority(store)

    # The zombie believes it is still the leader of an old term...
    class ZombieNode:
        node_id = "n1-zombie"
        state = RaftState.LEADER
        current_term = leader.current_term

        def __init__(self) -> None:
            self._index = 0

        def is_leader(self) -> bool:
            return True

        def submit_committed(self, command) -> int:
            self._index += 1
            return self._index

    zombie = ZombieNode()
    zombie_fence = RaftRemediationFence(node=zombie, authority=authority)

    # ...but a newer leader already acted in a higher term.
    authority.acquire(FencingToken(term=leader.current_term + 4, index=1))

    restarts: list[int] = []
    monkeypatch.setattr(
        allowlist,
        "TOOL_REGISTRY",
        {"fake_restart": lambda attempt: restarts.append(attempt) or {"ok": True}},
    )

    incident, plan, plan_record = _planned_incident(store, steps=1)
    result = execute_plan(store, incident, plan_record.id, plan, fence=zombie_fence)

    assert restarts == [], "a fenced zombie must never reach the restart tool"
    assert result.status is IncidentStatus.FAILED
    assert result.last_error_json["failure_reason"] == "leadership_lost"
    assert result.last_error_json["fencing_error"] == "StaleFencingToken"

    # The attempt is still auditable.
    actions = store.list_actions(incident_id=incident.id)
    assert actions[0].status.value == "FAILED"
    assert actions[0].error_json["failure_reason"] == "leadership_lost"
    assert actions[0].fencing_token is None


def test_partitioned_ex_leader_is_blocked_after_lease_expiry(monkeypatch, store, cluster):
    leader = _leader(cluster)
    restarts: list[int] = []
    monkeypatch.setattr(
        allowlist,
        "TOOL_REGISTRY",
        {"fake_restart": lambda attempt: restarts.append(attempt) or {"ok": True}},
    )
    fence = RaftRemediationFence(node=leader, authority=SQLiteFencingAuthority(store))

    cluster.isolate(leader.node_id)
    deadline = 0  # let the leader lease expire
    assert cluster.pump_until(lambda: not leader.is_leader(), timeout_s=2.0), deadline

    incident, plan, plan_record = _planned_incident(store, steps=1)
    result = execute_plan(store, incident, plan_record.id, plan, fence=fence)

    assert restarts == []
    assert result.status is IncidentStatus.FAILED
    assert result.last_error_json["fencing_error"] == "NotLeaderError"


def test_leadership_loss_mid_plan_escalates_and_stops_execution(monkeypatch, store):
    restarts: list[int] = []

    def fake_restart(attempt: int):
        restarts.append(attempt)
        return {"ok": True}

    monkeypatch.setattr(allowlist, "TOOL_REGISTRY", {"fake_restart": fake_restart})

    class FlakyFence:
        def __init__(self) -> None:
            self.calls = 0

        def authorize(self, **kwargs):
            self.calls += 1
            if self.calls > 1:
                raise NotLeaderError("lost leadership between steps")
            return FencingToken(term=3, index=100)

    incident, plan, plan_record = _planned_incident(store, steps=3)
    result = execute_plan(store, incident, plan_record.id, plan, fence=FlakyFence())

    assert restarts == [0], "steps after the lost lease must not run"
    assert result.status is IncidentStatus.NEEDS_HUMAN
    assert result.last_error_json["failure_reason"] == "leadership_lost"
    assert result.last_error_json["partial_plan"] is True


def test_executor_without_a_fence_keeps_legacy_behaviour(monkeypatch, store):
    monkeypatch.setattr(
        allowlist, "TOOL_REGISTRY", {"fake_restart": lambda attempt: {"ok": True}}
    )
    incident, plan, plan_record = _planned_incident(store, steps=1)

    result = execute_plan(store, incident, plan_record.id, plan)

    assert result.status is IncidentStatus.RESOLVED
    assert store.list_actions(incident_id=incident.id)[0].fencing_token is None


def test_local_fence_is_monotonic_for_single_node_mode():
    fence = LocalFencingFence()
    tokens = [fence.authorize(tool="restart_container") for _ in range(3)]
    assert tokens == sorted(tokens)
    assert len(set(tokens)) == 3
    assert fence.authority.watermark() == tokens[-1]


# ---------------------------------------------------------------------------
# Leadership announcement
# ---------------------------------------------------------------------------
def test_new_leader_announces_its_epoch_to_the_authority(store, cluster):
    authority = SQLiteFencingAuthority(store)
    for node in cluster.nodes.values():
        node.add_leadership_listener(
            leadership_listener(RaftRemediationFence(node=node, authority=authority))
        )

    assert cluster.pump_until(lambda: cluster.leader() is not None, timeout_s=5.0)
    leader = cluster.leader()

    watermark = authority.watermark()
    assert watermark is not None
    assert watermark.term == leader.current_term
    assert watermark.index >= 1


def test_local_fence_resumes_from_the_persisted_watermark(store):
    """A restarted single-node controller must not issue a stale token."""
    first = LocalFencingFence(SQLiteFencingAuthority(store))
    tokens = [first.authorize(tool="restart_container") for _ in range(2)]

    restarted = LocalFencingFence(SQLiteFencingAuthority(store))
    resumed = restarted.authorize(tool="restart_container")

    assert resumed > tokens[-1]
    assert store.get_fencing_watermark() == (resumed.term, resumed.index)


def test_initialize_migrates_legacy_actions_table(tmp_path):
    """Databases created before fencing existed gain the new columns."""
    import sqlite3

    db_path = tmp_path / "legacy.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE incidents (
            id TEXT PRIMARY KEY,
            type TEXT NOT NULL,
            status TEXT NOT NULL,
            summary TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 0,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            last_error_json TEXT
        );
        CREATE TABLE actions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            incident_id TEXT NOT NULL,
            plan_id INTEGER,
            step_index INTEGER NOT NULL,
            tool TEXT NOT NULL,
            params_json TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            result_json TEXT,
            error_json TEXT
        );
        INSERT INTO incidents VALUES (
            'legacy-incident', 'APP_CRASH_LOOP', 'RESOLVED', 'legacy', '2026-01-01T00:00:00+00:00',
            '2026-01-01T00:00:00+00:00', 1, 1, NULL
        );
        INSERT INTO actions (
            incident_id, step_index, tool, params_json, status, started_at
        ) VALUES ('legacy-incident', 0, 'restart_container', '{}', 'SUCCEEDED', '2026-01-01T00:00:00+00:00');
        """
    )
    conn.close()

    store = SQLiteStore(db_path)
    store.initialize()

    actions = store.list_actions()
    assert len(actions) == 1
    assert actions[0].fencing_token is None
    assert SQLiteFencingAuthority(store).watermark() is None
    SQLiteFencingAuthority(store).acquire(FencingToken(term=1, index=0))
    assert store.get_fencing_watermark() == (1, 0)


def test_build_orchestrator_fences_actions_even_without_raft(store):
    from unittest.mock import MagicMock

    from agent.core.worker import build_orchestrator
    from agent.raft.leadership import LocalFencingFence

    orchestrator = build_orchestrator(store, docker_client=MagicMock(), health_client=MagicMock())
    assert isinstance(orchestrator.fence, LocalFencingFence)

    raft_fence = MagicMock()
    with_raft = build_orchestrator(
        store,
        docker_client=MagicMock(),
        health_client=MagicMock(),
        fence=raft_fence,
    )
    assert with_raft.fence is raft_fence
