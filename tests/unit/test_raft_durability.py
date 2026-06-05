"""Crash tests and recovery benchmark: pytest -s tests/unit/test_raft_durability.py"""

import multiprocessing
import signal
import time
from datetime import UTC, datetime
from statistics import median

import pytest
from fastapi.testclient import TestClient

from agent.api.main import app
from agent.models.incident import IncidentCandidate, IncidentType
from agent.models.incident import IncidentStatus as Status
from agent.models.plan import Plan
from agent.observer.observer import Observation
from agent.raft.messages import (
    AppendEntriesRequest,
    InstallSnapshotRequest,
    LogEntry,
    RequestVoteRequest,
)
from agent.raft.node import RaftNode, RaftState
from agent.raft.snapshot import Snapshot
from agent.raft.transport import InProcessTransport
from agent.storage.raft_store import RaftStore
from agent.storage.store import OptimisticLockError


def _state(store):
    incidents = store.list_incidents()
    return (
        store.node.snapshot(),
        incidents,
        store.list_actions(),
        store.latest_plan_for_incident(incidents[0].id),
        store.list_observations(),
    )


def _write_until_killed(directory, threshold, pipe):
    store = RaftStore("a", data_dir=directory, snapshot_threshold=threshold)
    store.node.tick(float("inf"))
    _, [incident] = store.persist_detection(
        [Observation(datetime.now(UTC), "nginx", "health", {"status": 503})],
        [IncidentCandidate(type=IncidentType.NGINX_CONFIG_ERROR, summary="broken config")],
    )
    plan = store.create_plan(
        Plan(incident_id=incident.id, rationale="test", risk_level="low", steps=[])
    )
    for version, (before, after) in enumerate(
        [(Status.OPEN, Status.PLANNED), (Status.PLANNED, Status.IN_PROGRESS)]
    ):
        store.transition_incident(
            incident.id, from_status=before, to_status=after, expected_version=version
        )
    action = store.record_action_started(
        incident_id=incident.id,
        step_index=0,
        tool="noop",
        params_json={"key": "value"},
        plan_id=plan.id,
        fencing_term=1,
        fencing_index=5,
    )
    # Repeat a small deterministic state update to hold materialized size constant.
    for i in range(1000):
        store.finish_action(action.id, status="SUCCEEDED", result_json={"iteration": i})
    store.transition_incident(
        incident.id, from_status=Status.IN_PROGRESS, to_status=Status.RESOLVED, expected_version=2
    )
    pipe.send(_state(store))
    signal.pause()


@pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="requires POSIX")
def test_sigkill_exact_recovery_and_compaction_time(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    measurements = []
    for threshold in (10000, 1000):
        directory = tmp_path / str(threshold)
        reader, writer = ctx.Pipe(duplex=False)
        child = ctx.Process(target=_write_until_killed, args=(directory, threshold, writer))
        child.start()
        writer.close()
        try:
            assert reader.poll(60)
            expected = reader.recv()
        finally:
            child.kill()
            child.join(5)
            reader.close()
        assert child.exitcode == -signal.SIGKILL
        info = expected[0]
        info.update(state="FOLLOWER", is_leader=False, leader_id=None)
        samples = []
        for _ in range(3):
            start = time.perf_counter()
            restored = RaftStore("a", data_dir=directory, snapshot_threshold=threshold)
            samples.append(time.perf_counter() - start)
            assert _state(restored) == expected
            assert restored.node.last_applied == info["commit_index"] == 1007
            assert restored.node.log[0].index == (1000 if threshold == 1000 else 0)
        measurements.append((median(samples), (directory / "raft.wal").stat().st_size))
    (before, size), (after, compact) = measurements
    print(
        f"Recovery median: WAL {before*1000:.2f} ms ({size} bytes), compacted {after*1000:.2f} ms ({compact} bytes), {before/after:.1f}x"
    )
    assert compact < size


def test_vote_conflict_and_torn_tail(tmp_path):
    node = RaftNode("n", data_dir=tmp_path)
    assert node.handle_request_vote(RequestVoteRequest(1, "a", 0, 0)).vote_granted
    path = tmp_path / "raft.wal"
    with path.open("ab") as f:
        f.write(b"02f7")
    node = RaftNode("n", data_dir=tmp_path)
    assert not node.handle_request_vote(RequestVoteRequest(1, "b", 0, 0)).vote_granted
    assert node.handle_append_entries(
        AppendEntriesRequest(1, "a", 0, 0, (LogEntry(1, 1, b"old"), LogEntry(1, 2, b"old")))
    ).success
    assert node.handle_append_entries(
        AppendEntriesRequest(2, "b", 0, 0, (LogEntry(2, 1, b"new"),), 1)
    ).success
    applied = []
    node = RaftNode("n", data_dir=tmp_path, on_commit=applied.append)
    assert node.current_term == 2 and node.last_log_index == 1
    assert applied == [LogEntry(2, 1, b"new")]
    path.write_bytes(path.read_bytes().replace(b'"term":1', b'"term":9', 1))
    with pytest.raises(ValueError, match="CRC"):
        RaftNode("n", data_dir=tmp_path)


def test_failed_sync_disables_voting(tmp_path, monkeypatch):
    node = RaftNode("n", data_dir=tmp_path)

    def fail(fd):
        raise OSError("disk error")

    monkeypatch.setattr("os.fsync", fail)
    with pytest.raises(OSError):
        node.handle_request_vote(RequestVoteRequest(2, "b", 0, 0))
    assert node.state == RaftState.STOPPED
    assert not node.handle_request_vote(RequestVoteRequest(2, "c", 0, 0)).vote_granted


def _elect(tmp_path):
    bus = InProcessTransport(queued=False)
    replicas = [
        RaftStore(
            name,
            [n for n in "abc" if n != name],
            bus,
            data_dir=tmp_path / name,
            snapshot_threshold=3,
            clock=lambda: 0.0,
        )
        for name in "abc"
    ]
    replicas[0].node.tick(1)
    return bus, replicas


def test_lagging_follower_installs_and_replays_suffix(tmp_path):
    bus, (a, b, c) = _elect(tmp_path)
    bus.isolate("c")
    incident = a.create_incident("test", "summary")
    a.transition_incident(
        incident.id, from_status=Status.OPEN, to_status=Status.PLANNED, expected_version=0
    )
    with pytest.raises(OptimisticLockError):
        a.transition_incident(
            incident.id, from_status=Status.OPEN, to_status=Status.PLANNED, expected_version=0
        )
    assert a.node.log[0].index == 3 and c.node.last_log_index == 0
    bus.heal("c")
    a.node.tick(0.06)
    a.node.tick(0.12)
    assert c.node.log == a.node.log
    assert c.node.commit_index == 4
    assert c.list_incidents() == b.list_incidents() == a.list_incidents()
    restored = RaftStore("c", data_dir=tmp_path / "c")
    assert restored.node.log == a.node.log
    assert restored.list_incidents() == a.list_incidents()


def test_api_read_requires_current_term_and_fresh_quorum(tmp_path, monkeypatch):
    bus, (leader, follower, _) = _elect(tmp_path)
    monkeypatch.setenv("RAFT_NODE_ID", "a")
    monkeypatch.setattr(app.state, "raft_store", leader, raising=False)
    with TestClient(app) as client:
        assert client.get("/incidents").status_code == 503  # uncommitted marker
        incident = leader.create_incident("test", "summary")
        response = client.get("/incidents")
        assert response.json()[0]["id"] == incident.id
        bus.isolate("a")
        assert leader.node.is_leader()  # lease is not sufficient
        assert client.get("/incidents").status_code == 503
        app.state.raft_store = follower
        response = client.get("/incidents")
        assert response.status_code == 503 and response.json()["detail"]["leader"] == "a"


def test_grpc_install_snapshot(tmp_path):
    pytest.importorskip("grpc")
    from agent.raft.grpc_transport import GrpcTransport, serve_node

    applied = []
    node = RaftNode("f", data_dir=tmp_path, save_state=lambda: b"", restore_state=applied.append)
    with serve_node(node, "127.0.0.1:0") as server:
        client = GrpcTransport({"f": f"127.0.0.1:{server.port}"})
        try:
            request = InstallSnapshotRequest(7, "a", Snapshot(42, 6, b"materialized").encode())
            reply = client.request("a", "f", request)
            assert reply.success and reply.match_index == 42
            assert client.request("a", "f", request).success
            assert applied == [b"materialized"]
        finally:
            client.close()


def test_checkpoint_retains_uncommitted_suffix_and_vote(tmp_path):
    applied = []
    node = RaftNode(
        "f",
        data_dir=tmp_path,
        snapshot_threshold=2,
        on_commit=lambda e: applied.append(e.command),
        save_state=lambda: b"".join(applied),
        restore_state=applied.append,
    )
    assert node.handle_request_vote(RequestVoteRequest(4, "a", 0, 0)).vote_granted
    entries = tuple(LogEntry(4, i, bytes([i])) for i in range(1, 4))
    assert node.handle_append_entries(AppendEntriesRequest(4, "a", 0, 0, entries, 2)).success
    assert applied == [b"\x01", b"\x02"]
    applied.clear()
    restored = RaftNode(
        "f",
        data_dir=tmp_path,
        on_commit=lambda e: applied.append(e.command),
        save_state=lambda: b"".join(applied),
        restore_state=applied.append,
    )
    assert applied == [b"\x01\x02"]
    assert restored.log[-1] == entries[-1] and restored.commit_index == 2
    assert not restored.handle_request_vote(RequestVoteRequest(4, "b", 3, 4)).vote_granted
    assert restored.handle_append_entries(AppendEntriesRequest(4, "a", 3, 4, (), 3)).success
    assert applied == [b"\x01\x02", b"\x03"]


def _interrupt_checkpoint(directory, after_rename):
    import os
    from unittest.mock import patch

    replace = os.replace

    def crash(src, dst):
        if after_rename:
            replace(src, dst)
        os.kill(os.getpid(), signal.SIGKILL)

    store = RaftStore("n", data_dir=directory, snapshot_threshold=2)
    store.node.tick(float("inf"))
    with patch("agent.raft.wal.os.replace", crash):
        store.create_incident("error", "interrupted checkpoint")


@pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="requires POSIX")
@pytest.mark.parametrize("after_rename", [False, True])
def test_sigkill_during_checkpoint(tmp_path, after_rename):
    child = multiprocessing.get_context("spawn").Process(
        target=_interrupt_checkpoint, args=(tmp_path, after_rename)
    )
    child.start()
    child.join(15)
    if child.is_alive():
        child.kill()
        child.join()
        pytest.fail("checkpoint did not complete")
    assert child.exitcode == -signal.SIGKILL
    store = RaftStore("n", data_dir=tmp_path)
    assert store.node.log[0].index == (2 if after_rename else 0)
    assert store.node.commit_index == store.node.last_applied == 2
    assert [i.summary for i in store.list_incidents()] == ["interrupted checkpoint"]


def test_snapshot_crc_rejected_before_replacing_state(tmp_path):
    store = RaftStore("a", data_dir=tmp_path)
    store.node.tick(float("inf"))
    incident = store.create_incident("test", "original")
    data = Snapshot(5, 2, b"bad").encode()
    with pytest.raises(ValueError, match="CRC"):
        store.node.handle_install_snapshot(
            InstallSnapshotRequest(2, "b", data[:-1] + bytes([data[-1] ^ 1]))
        )
    restored = RaftStore("a", data_dir=tmp_path)
    assert restored.list_incidents() == [incident]
    assert restored.node.current_term == 2


def test_recovery_is_a_committed_command_not_a_restart_side_effect(tmp_path):
    from agent.storage.raft_store import recovery_command

    store = RaftStore("n", data_dir=tmp_path, leadership_command=recovery_command)
    store.node.tick(float("inf"))
    incident = store.create_incident("test", "interrupted", status=Status.IN_PROGRESS)
    restarted = RaftStore("n", data_dir=tmp_path, leadership_command=recovery_command)
    assert restarted.get_incident(incident.id) == incident
    restarted.node.tick(float("inf"))
    recovered = restarted.get_incident(incident.id)
    assert recovered.status is Status.NEEDS_HUMAN and recovered.version == 1
    assert RaftStore("n", data_dir=tmp_path).get_incident(incident.id) == recovered
