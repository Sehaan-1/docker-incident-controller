"""Fast unit tests for the chaos harness itself.

These do not start a cluster; they pin the pieces the cluster scenarios rely
on: the network model's partitioning/latency/loss semantics, the leadership
timeline replay (including overlap detection), the state-hash canonicalisation,
and the fake sandbox's fault semantics.
"""

from __future__ import annotations

import time

import pytest

from agent.chaos.consistency import compare_logs, node_state_hash, node_state_payload
from agent.chaos.injection import SimulatedFaults
from agent.chaos.network import LOSSY, SATURATED, NetworkModel, NetworkProfile
from agent.chaos.sandbox import FakeSandbox
from agent.chaos.trace import Trace
from agent.models.incident import IncidentStatus
from agent.raft.messages import AppendEntriesRequest, LogEntry, RequestVoteRequest
from agent.raft.node import RaftNode


def _node(name: str, model: NetworkModel, peers: list[str]) -> RaftNode:
    return RaftNode(
        name,
        peers,
        model,
        election_timeout_range=(10.0, 20.0),
        heartbeat_interval_s=1.0,
        tick_interval_s=0.5,
        clock=lambda: 0.0,
    )


# ---------------------------------------------------------------------------
# Network model
# ---------------------------------------------------------------------------
def test_clean_network_delivers_inline():
    model = NetworkModel()
    a, b = _node("a", model, ["b"]), _node("b", model, ["a"])
    response = model.request("a", "b", AppendEntriesRequest(1, "a", 0, 0))
    assert response is not None and response.success
    assert model.counters["a"].delivered == 1
    assert model.observed_loss() == 0.0
    assert a and b  # keep references alive


def test_partition_blocks_both_directions_and_heals():
    model = NetworkModel()
    _node("a", model, ["b", "c"])
    _node("b", model, ["a", "c"])
    _node("c", model, ["a", "b"])
    model.split(["a"], ["b", "c"])

    assert model.reachable("b", "c")
    assert not model.reachable("a", "b")
    assert not model.reachable("b", "a")
    assert model.request("a", "b", RequestVoteRequest(1, "a", 0, 0)) is None
    assert model.counters["a"].dropped_partition == 1

    model.heal()
    assert model.reachable("a", "b")
    assert model.request("a", "b", RequestVoteRequest(1, "a", 0, 0)) is not None


def test_delay_is_asynchronous_and_released_by_pump(monkeypatch):
    clock = {"now": 100.0}
    model = NetworkModel(profile=NetworkProfile("slow", delay_ms=50), clock=lambda: clock["now"])
    _node("a", model, ["b"])
    _node("b", model, ["a"])

    assert model.request("a", "b", AppendEntriesRequest(1, "a", 0, 0)) is None
    assert model.pending("b") == 0
    model.pump(100.02)
    assert model.pending("b") == 0
    model.pump(100.06)
    assert model.pending("b") == 1
    assert model.counters["a"].delivered == 1


def test_loss_is_seeded_and_observable():
    def observed(seed: int) -> float:
        model = NetworkModel(profile=LOSSY, seed=seed)
        _node("a", model, ["b"])
        _node("b", model, ["a"])
        for _ in range(500):
            model.request("a", "b", AppendEntriesRequest(1, "a", 0, 0))
            model.pump(time.monotonic() + 1.0)
        return model.observed_loss()

    first = observed(7)
    assert 0.02 < first < 0.20  # ~10% configured
    assert observed(7) == first  # deterministic for a seed


def test_profile_validation():
    with pytest.raises(ValueError):
        NetworkProfile("bad", delay_ms=-1)
    with pytest.raises(ValueError):
        NetworkProfile("bad", loss=1.0)
    assert SATURATED.loss > 0


# ---------------------------------------------------------------------------
# Timeline
# ---------------------------------------------------------------------------
def test_leader_intervals_and_concurrent_windows():
    trace = Trace(clock=lambda: 0.0)
    trace.restart()
    trace.record("leader", "a", is_leader=True, term=1, generation=1)
    # Shift time by using the internal clock.
    trace._clock = lambda: 1.0  # noqa: SLF001
    trace.record("leader", "b", is_leader=True, term=2, generation=1)
    trace._clock = lambda: 2.0  # noqa: SLF001
    trace.record("leader", "a", is_leader=False, term=2, generation=1)
    trace._clock = lambda: 3.0  # noqa: SLF001
    trace.record("leader", "b", is_leader=False, term=2, generation=1)

    intervals = trace.leader_intervals(end=3.0)
    assert [(i.node_id, i.term, i.start, i.end) for i in intervals] == [
        ("a", 1, 0.0, 2.0),
        ("b", 2, 1.0, 3.0),
    ]
    overlaps = trace.concurrent_leaders()
    assert overlaps == [(1.0, 2.0, ("a", "b"))]


def test_executions_during_windows_and_first_leader_after():
    trace = Trace(clock=lambda: 0.0)
    trace.restart()
    trace._clock = lambda: 0.5  # noqa: SLF001
    trace.record_execution("zombie", "restart_container:nginx", epoch=1)
    trace._clock = lambda: 2.0  # noqa: SLF001
    trace.record("leader", "b", is_leader=True, term=2, generation=2)

    assert [e.node_id for e in trace.executions_during(0.0, 1.0)] == ["zombie"]
    assert trace.executions_during(1.0, 2.0) == []
    event = trace.first_leader_after(1.0, exclude="a")
    assert event is not None and event.target == "b"


# ---------------------------------------------------------------------------
# Sandbox + hashing
# ---------------------------------------------------------------------------
def test_fake_sandbox_faults_drive_observation():
    trace = Trace()
    trace.restart()
    sandbox = FakeSandbox(SimulatedFaults(), trace)
    client = sandbox.docker_client()

    assert sandbox.inspect("nginx")["State"]["Running"] is True
    assert sandbox.health_status() == 200

    sandbox.faults.break_nginx_config()
    inspect = sandbox.inspect("nginx")
    assert inspect["State"]["Restarting"] is True
    assert "unknown directive" in sandbox.logs("nginx")
    assert sandbox.health_status() == 503

    sandbox.faults.app_crash_enabled = True
    counts = [sandbox.inspect("app")["RestartCount"] for _ in range(4)]
    assert counts == [1, 2, 3, 3]  # climbs to the detector threshold, then holds
    assert client.container_logs(sandbox._ids["app"]).startswith("Traceback")


def test_sandbox_restart_records_epoch_and_owner():
    trace = Trace()
    trace.restart()
    sandbox = FakeSandbox(SimulatedFaults(), trace)
    sandbox.bind_replica("agent-3")
    sandbox.bind_epoch("agent-3", 7)
    sandbox.restart("nginx", "agent-3")
    sandbox.release_replica()
    (execution,) = trace.executions
    assert execution.node_id == "agent-3"
    assert execution.epoch == 7
    assert sandbox.restarts == [("nginx", "agent-3")]


class _FakeReplica:
    def __init__(self, node_id, incidents=(), actions=(), observations=(), plans=None):
        self.node = type(
            "N",
            (),
            {
                "node_id": node_id,
                "current_term": 1,
                "commit_index": 3,
                "last_applied": 3,
                "last_log_index": 3,
                "state": type("S", (), {"value": "FOLLOWER"})(),
                "log": [LogEntry(0, 0), LogEntry(1, 1, b"a")],
            },
        )()
        self._incidents = list(incidents)
        self._actions = list(actions)
        self._observations = list(observations)
        self._plans = plans or {}

    def list_incidents(self, status=None):
        return list(self._incidents)

    def list_actions(self, incident_id=None):
        return list(self._actions)

    def list_observations(self, limit=100):
        return list(self._observations)[:limit]

    def latest_plan_for_incident(self, incident_id):
        return self._plans.get(incident_id)


def test_state_hash_ignores_row_order_but_detects_status_change():
    from datetime import UTC, datetime

    from agent.models.incident import ActionRecord, IncidentRecord, ActionStatus

    now = datetime(2026, 5, 16, tzinfo=UTC)

    def incident(status, version, incident_id):
        return IncidentRecord(
            id=incident_id,
            type="NGINX_CONFIG_ERROR",
            status=status,
            summary="s",
            created_at=now,
            updated_at=now,
            version=version,
            attempt_count=0,
        )

    def action(action_id, incident_id):
        return ActionRecord(
            id=action_id,
            incident_id=incident_id,
            step_index=0,
            tool="restart_container",
            params_json={},
            status=ActionStatus.SUCCEEDED,
            started_at=now,
            fencing_term=1,
            fencing_index=9,
        )

    a1, a2 = incident(IncidentStatus.RESOLVED, 3, "a"), incident(IncidentStatus.RESOLVED, 3, "b")
    one = _FakeReplica("n1", [a1, a2], [action(1, "a"), action(2, "b")], [])
    reordered = _FakeReplica(
        "n2",
        [a2, a1],
        [action(2, "b"), action(1, "a")],
        [],
    )
    assert node_state_hash(one) == node_state_hash(reordered)

    divergent = _FakeReplica(
        "n3",
        [incident(IncidentStatus.OPEN, 0, "a"), a2],
        [action(1, "a"), action(2, "b")],
        [],
    )
    assert node_state_hash(one) != node_state_hash(divergent)
    assert node_state_payload(one)["actions"][0]["fence"] == (1, 9)


def test_compare_logs_aligns_on_highest_snapshot_base():
    class Node:
        def __init__(self, node_id, entries):
            self.node_id = node_id
            self.log = entries
            self.last_log_index = entries[-1].index

    short = Node("short", [LogEntry(0, 0), LogEntry(1, 1, b"a"), LogEntry(1, 2, b"b")])
    compacted = Node("compacted", [LogEntry(1, 2, b"b")])
    diverged = Node("diverged", [LogEntry(1, 1, b"a"), LogEntry(1, 2, b"zzz")])

    aligned = compare_logs([short, compacted])
    assert aligned["equal"] is True
    assert aligned["from_index"] == 2

    assert compare_logs([short, diverged])["equal"] is False


# ---------------------------------------------------------------------------
# Benchmarks
# ---------------------------------------------------------------------------
def test_recovery_benchmark_compares_like_with_like(tmp_path):
    from agent.chaos.bench import benchmark_recovery

    bench = benchmark_recovery(tmp_path, entries=60, compact_threshold=20, repeats=2)
    assert bench.full.mode == "full-wal" and bench.compacted.mode == "snapshot"
    assert bench.compacted.snapshot_base_index > bench.full.snapshot_base_index
    assert bench.compacted.wal_bytes < bench.full.wal_bytes
    assert bench.speedup > 0
    assert bench.full.commit_index >= 60


# ---------------------------------------------------------------------------
# Report + CLI plumbing
# ---------------------------------------------------------------------------
def test_report_renders_every_section(tmp_path):
    from agent.chaos.report import render_report
    from agent.chaos.scenarios import Invariant, ScenarioResult
    from agent.chaos.trace import Trace

    trace = Trace()
    trace.restart()
    trace.record("fault", "nginx", fault="break_nginx_config")
    result = ScenarioResult(
        name="demo",
        description="demo scenario",
        duration_s=trace.elapsed,
        invariants=[Invariant("exactly_once", True, "1 restart", {"n": 1})],
        measurements={
            "failovers": [
                {"killed": "a", "new_leader": "b", "new_term": 2, "failover_s": 0.25}
            ],
            "observed_loss": 0.1,
            "configured_loss": 0.1,
            "messages": {"sent": 10, "delivered": 9},
        },
        trace=trace.as_dict(name="demo"),
        convergence={
            "state_hashes": {"n1": "abc123def456"},
            "positions": {
                "n1": {"commit_index": 4, "last_applied": 4, "term": 1, "state": "FOLLOWER"}
            },
        },
    )
    markdown = render_report([result], mode="unit", command="pytest")
    assert "**Overall: PASS**" in markdown
    assert "| `exactly_once` | ✅ |" in markdown
    assert "Median **0.250 s**" in markdown
    assert "`demo`" in markdown
    assert "chaos/run_suite.py --mode in-process" in markdown
    assert "`abc123def456…`" in markdown


def test_run_suite_cli_writes_report_and_json(tmp_path, monkeypatch, capsys):
    from chaos import run_suite

    report = tmp_path / "report.md"
    payload = tmp_path / "results.json"
    exit_code = run_suite.main(
        [
            "--scenarios",
            "baseline",
            "--report",
            str(report),
            "--json",
            str(payload),
            "--workdir",
            str(tmp_path / "work"),
            "--fail-on-invariant",
        ]
    )
    assert exit_code == 0
    assert report.exists() and payload.exists()
    import json

    document = json.loads(payload.read_text())
    assert document["passed"] is True
    assert document["scenarios"][0]["name"] == "baseline"
    assert "all invariants held" in capsys.readouterr().out


def test_run_suite_cli_rejects_unknown_scenario(tmp_path):
    from chaos import run_suite

    with pytest.raises(SystemExit, match="unknown scenario"):
        run_suite.main(["--scenarios", "nope", "--report", str(tmp_path / "r.md")])


def test_docker_runner_refuses_without_docker(tmp_path, monkeypatch):
    from agent.chaos import docker_runner

    monkeypatch.setattr(docker_runner.shutil, "which", lambda name: None)
    with pytest.raises(docker_runner.DockerError, match="docker is not installed"):
        docker_runner.run_docker_suite(None, project_dir=tmp_path)


def test_fault_injection_scripts_match_the_harness(tmp_path):
    """The shell scripts and ``SandboxFaults`` must inject the same fault."""
    import json

    from agent.chaos.injection import BROKEN_NGINX_CONFIG, SandboxFaults

    nginx_conf = tmp_path / "nginx_conf"
    runtime = tmp_path / "runtime"
    known_good = tmp_path / "site.conf"
    known_good.write_text("server { listen 80; }\n", encoding="utf-8")
    faults = SandboxFaults(nginx_conf, runtime, known_good)

    faults.break_nginx_config()
    assert (nginx_conf / "site.conf").read_text(encoding="utf-8") == BROKEN_NGINX_CONFIG
    faults.enable_app_crash()
    assert json.loads((runtime / "flags.json").read_text()) == {"crash_on_start": True}

    faults.clear_nginx_config()
    assert (nginx_conf / "site.conf").read_text(encoding="utf-8") == "server { listen 80; }\n"
    faults.clear_app_crash()
    assert json.loads((runtime / "flags.json").read_text()) == {"crash_on_start": False}
    assert [entry["action"] for entry in faults.history] == [
        "break_nginx_config",
        "enable_app_crash",
        "clear_nginx_config",
        "clear_app_crash",
    ]
