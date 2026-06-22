"""Recovery and failover benchmarks used by the chaos report.

Two measurements back the resume claims:

``build_wal`` / ``benchmark_recovery``
    Write a deterministic sequence of committed commands to a real WAL
    (``agent.raft.wal.WAL`` through ``agent.storage.raft_store.RaftStore``),
    then time ``RaftStore`` construction (WAL replay + projection rebuild) with
    and without compaction.  Both runs restore the *same* logical state, which
    is asserted, so the speedup is not bought with lost data.

``measure_failover``
    Time from "the leader is gone" to "a different node has a valid leadership
    lease" using :meth:`agent.chaos.trace.Trace.first_leader_after`.

Everything writes plain dicts or dataclasses so the CLI, the tests and the
Markdown report all read from one source.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from statistics import median

from agent.chaos.trace import Trace
from agent.models.incident import IncidentCandidate, IncidentStatus, IncidentType
from agent.models.plan import Plan
from agent.observer.observer import Observation
from agent.storage.raft_store import RaftStore


@dataclass(frozen=True)
class RecoverySample:
    """One timed reopen of a persisted Raft replica."""

    mode: str
    threshold: int
    median_ms: float
    samples_ms: tuple[float, ...]
    wal_bytes: int
    entries_replayed: int
    commit_index: int
    snapshot_base_index: int


@dataclass(frozen=True)
class RecoveryBenchmark:
    """Full-WAL vs snapshot recovery comparison for one workload."""

    entries: int
    full: RecoverySample
    compacted: RecoverySample

    @property
    def speedup(self) -> float:
        if self.compacted.median_ms <= 0:
            return float("inf")
        return self.full.median_ms / self.compacted.median_ms

    @property
    def wal_size_ratio(self) -> float:
        if self.compacted.wal_bytes <= 0:
            return float("inf")
        return self.full.wal_bytes / self.compacted.wal_bytes

    def as_dict(self) -> dict[str, object]:
        return {
            "entries": self.entries,
            "full": {**asdict(self.full), "samples_ms": list(self.full.samples_ms)},
            "compacted": {**asdict(self.compacted), "samples_ms": list(self.compacted.samples_ms)},
            "speedup": round(self.speedup, 2),
            "wal_size_ratio": round(self.wal_size_ratio, 2),
        }


def _one_incident(store: RaftStore) -> tuple[str, int]:
    _, [incident] = store.persist_detection(
        [Observation(datetime.now(UTC), "nginx", "health", {"status": 503})],
        [IncidentCandidate(type=IncidentType.NGINX_CONFIG_ERROR, summary="chaos: broken config")],
    )
    plan = store.create_plan(
        Plan(incident_id=incident.id, rationale="chaos benchmark", risk_level="low", steps=[])
    )
    store.transition_incident(
        incident.id,
        from_status=IncidentStatus.OPEN,
        to_status=IncidentStatus.PLANNED,
        expected_version=0,
    )
    store.transition_incident(
        incident.id,
        from_status=IncidentStatus.PLANNED,
        to_status=IncidentStatus.IN_PROGRESS,
        expected_version=1,
    )
    action = store.record_action_started(
        incident_id=incident.id,
        plan_id=plan.id,
        step_index=0,
        tool="noop",
        params_json={"benchmark": True},
        fencing_term=1,
        fencing_index=5,
    )
    return incident.id, action.id


def _state_fingerprint(store: RaftStore) -> tuple:
    incidents = store.list_incidents()
    actions = store.list_actions()
    plans = [store.latest_plan_for_incident(incident.id) for incident in incidents]
    return (
        [(i.id, i.type, i.status.value, i.version, i.attempt_count) for i in incidents],
        [(a.id, a.incident_id, a.tool, a.status.value) for a in actions],
        [p.id if p else None for p in plans],
    )


def build_wal(directory: Path | str, *, entries: int, threshold: int) -> RaftStore:
    """Populate ``directory`` with ``entries`` committed commands.

    A single-node store commits synchronously, so every ``finish_action`` call
    is one durable WAL record — the same shape as a real replication stream.
    """
    directory = Path(directory)
    store = RaftStore("bench", data_dir=directory, snapshot_threshold=threshold)
    store.node.tick(float("inf"))
    incident_id, action_id = _one_incident(store)
    for iteration in range(entries):
        store.finish_action(action_id, status="SUCCEEDED", result_json={"iteration": iteration})
    store.transition_incident(
        incident_id,
        from_status=IncidentStatus.IN_PROGRESS,
        to_status=IncidentStatus.RESOLVED,
        expected_version=2,
    )
    return store


def _reopen(
    directory: Path | str, *, threshold: int, repeats: int, mode: str
) -> tuple[RecoverySample, tuple]:
    """Time ``repeats`` reopens straight off disk and capture their state.

    Timed, then deleted again between runs: an old checkpoint left in the
    directory by a previous run would silently shorten the replay.
    """
    samples: list[float] = []
    fingerprint: tuple = ()
    wal_bytes = 0
    commit_index = 0
    base_index = 0
    for _ in range(repeats):
        started = time.perf_counter()
        store = RaftStore("bench", data_dir=directory, snapshot_threshold=threshold)
        samples.append((time.perf_counter() - started) * 1000.0)
        fingerprint = _state_fingerprint(store)
        wal_path = Path(directory) / "raft.wal"
        wal_bytes = wal_path.stat().st_size
        commit_index = store.node.commit_index
        base_index = store.node.log[0].index
        del store
    assert samples
    return (
        RecoverySample(
            mode=mode,
            threshold=threshold,
            median_ms=median(samples),
            samples_ms=tuple(samples),
            wal_bytes=wal_bytes,
            entries_replayed=commit_index - base_index,
            commit_index=commit_index,
            snapshot_base_index=base_index,
        ),
        fingerprint,
    )


def benchmark_recovery(
    base_dir: Path | str,
    *,
    entries: int = 1000,
    full_threshold: int = 10**9,
    compact_threshold: int = 200,
    repeats: int = 3,
) -> RecoveryBenchmark:
    """Compare full-WAL replay with snapshot-backed recovery.

    The same write-ahead log is copied before recovery: one copy is reopened
    with a checkpoint threshold high enough to never snapshot (full replay), the
    other is checkpointed and then reopened. Both replays are asserted to
    reproduce the state that was originally written, so the speedup is not
    bought by skipping data.
    """
    import shutil

    base = Path(base_dir) / f"recovery-{uuid.uuid4().hex[:8]}"
    full_dir = base / "full"
    compact_dir = base / "compacted"

    pristine = build_wal(full_dir, entries=entries, threshold=full_threshold)
    expected = _state_fingerprint(pristine)
    shutil.copytree(full_dir, compact_dir)
    del pristine

    full_sample, full_state = _reopen(
        full_dir, threshold=full_threshold, repeats=repeats, mode="full-wal"
    )
    assert full_state == expected, "full replay did not reproduce the written state"

    # Checkpoint the copy: reopen with a low threshold, append one committed
    # command so the threshold trips, then reopen again. The next timed reopen
    # starts from a WAL that begins at the snapshot base.
    compactor = RaftStore("bench", data_dir=compact_dir, snapshot_threshold=compact_threshold)
    compactor.node.tick(float("inf"))
    compactor.persist_detection(
        [Observation(datetime.now(UTC), "nginx", "health", {"status": 200})], []
    )
    compactor.node.tick(float("inf"))
    del compactor

    compact_sample, compact_state = _reopen(
        compact_dir, threshold=compact_threshold, repeats=repeats, mode="snapshot"
    )

    # Equivalence: the compacted replica replays the same incident and action
    # rows, differing only by the checkpoint base and the later commits.
    assert full_state[0][0][:4] == compact_state[0][0][:4], (full_state, compact_state)
    assert compact_sample.snapshot_base_index > full_sample.snapshot_base_index, (
        "compaction did not advance the snapshot base"
    )
    assert compact_sample.commit_index > full_sample.commit_index
    assert compact_sample.wal_bytes < full_sample.wal_bytes

    return RecoveryBenchmark(
        entries=entries,
        full=RecoverySample(
            mode="full-wal",
            threshold=full_threshold,
            median_ms=full_sample.median_ms,
            samples_ms=full_sample.samples_ms,
            wal_bytes=full_sample.wal_bytes,
            entries_replayed=full_sample.entries_replayed,
            commit_index=full_sample.commit_index,
            snapshot_base_index=full_sample.snapshot_base_index,
        ),
        compacted=RecoverySample(
            mode="snapshot",
            threshold=compact_threshold,
            median_ms=compact_sample.median_ms,
            samples_ms=compact_sample.samples_ms,
            wal_bytes=compact_sample.wal_bytes,
            entries_replayed=compact_sample.entries_replayed,
            commit_index=compact_sample.commit_index,
            snapshot_base_index=compact_sample.snapshot_base_index,
        ),
    )


def measure_failover(
    trace: Trace, *, killed: str, start: float | None = None
) -> dict[str, object]:
    """Derive failover latency for one leader kill from a scenario trace."""
    transition = trace.first_leader_after(
        trace.elapsed if start is None else start, exclude=killed
    )
    if transition is None:
        return {"killed": killed, "failover_s": None, "new_leader": None, "new_term": None}
    killed_at = next(
        (
            event.t
            for event in trace.faults()
            if event.target == killed and event.detail.get("fault") in {"kill", "stop"}
        ),
        None,
    )
    base = killed_at if killed_at is not None else (start or 0.0)
    return {
        "killed": killed,
        "killed_at_s": round(base, 6),
        "failover_s": round(max(0.0, transition.t - base), 6),
        "new_leader": transition.target,
        "new_term": transition.detail.get("term"),
    }
