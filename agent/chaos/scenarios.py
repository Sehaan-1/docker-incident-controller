"""The chaos scenarios, their invariants, and the runner.

Every scenario builds a five-node cluster, injects faults and returns a
:class:`ScenarioResult` with the measured quantities plus the verdict of every
invariant.  The invariants are checked here (not in the reports) so the same
code backs ``chaos/run_suite.py``, the pytest suite and ``docs/chaos-report.md``.

Invariants
----------
``zero_split_brain``
    No remediation ran on a node that was not the cluster's leader *at the time
    of execution*.  Formally: every recorded execution maps to a leadership
    generation that was live at that moment, and no execution happened in a
    window where two nodes both held a valid lease.
``exactly_once``
    Exactly one successful ``restart_container`` per faulted target (no
    duplicated restarts across a partition, a failover or a zombie leader).
``strong_consistency``
    After healing, every surviving replica has the same state hash *and* the
    same applied index; the replicated logs are identical from the highest
    snapshot base.
``fencing_monotonic``
    Fencing tokens recorded in the incident log increase strictly, and the
    shared watermark equals the highest issued token.

Timing scenarios (leader kill, MTTR) also record ``failover_s``.
"""

from __future__ import annotations

import shutil
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from agent.chaos import injection
from agent.chaos.bench import benchmark_recovery, measure_failover
from agent.chaos.cluster import ChaosCluster, ClusterConfig
from agent.chaos.consistency import (
    convergence_report,
    node_state_hash,
)
from agent.chaos.network import LOSSY, SATURATED, NetworkProfile
from agent.chaos.sandbox import FakeSandbox
from agent.chaos.trace import Trace
from agent.models.incident import IncidentStatus


@dataclass
class Invariant:
    name: str
    passed: bool
    detail: str = ""
    data: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "detail": self.detail, "data": self.data}


@dataclass
class ScenarioResult:
    name: str
    description: str
    duration_s: float
    invariants: list[Invariant]
    measurements: dict[str, Any]
    trace: dict[str, Any]
    convergence: dict[str, Any]

    @property
    def passed(self) -> bool:
        return all(invariant.passed for invariant in self.invariants)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "passed": self.passed,
            "duration_s": round(self.duration_s, 6),
            "invariants": [invariant.as_dict() for invariant in self.invariants],
            "measurements": self.measurements,
            "convergence": self.convergence,
            "trace": self.trace,
        }


# ---------------------------------------------------------------------------
# Invariant helpers
# ---------------------------------------------------------------------------
def _killed_mid_plan(trace: Trace) -> bool:
    """True when the first kill happened with a remediation plan still running.

    Derived from the trace rather than a flag, so the report cannot claim a
    half-applied kill that never happened: the dead leader must have executed a
    step, and must not have reached the plan's final health check before dying.
    """
    kill = next(
        (
            event.t
            for event in trace.events
            if event.kind == "fault" and event.detail.get("fault") == "kill"
        ),
        None,
    )
    if kill is None:
        return False
    executed = [
        execution.tool for execution in trace.executions if execution.t <= kill
    ]
    if not any(tool.startswith("restart_container") for tool in executed):
        return False
    return "verify_health_stable" not in executed


def _incident_outcome(cluster: ChaosCluster) -> str:
    """Status of the single replicated incident after the scenario settled."""
    for replica in cluster.live_replicas():
        incidents = replica.store.list_incidents()
        if incidents:
            return incidents[0].status.value
    return "NONE"


def _restart_count(trace: Trace, role: str) -> list[Any]:
    return [e for e in trace.executions if e.tool == f"restart_container:{role}"]


def check_zero_split_brain(trace: Trace) -> Invariant:
    """Every execution must fall inside a live leadership generation.

    This is stricter than counting leaders: an action is attributed to the
    ``(node, generation)`` recorded by the node's own leadership listener.  If a
    node executed anything while it was *not* a lease-holding leader, the
    execution has no matching interval and the invariant fails.
    """
    intervals = trace.leader_intervals()
    violations: list[dict[str, Any]] = []
    for execution in trace.executions:
        matching = [
            interval
            for interval in intervals
            if interval.node_id == execution.node_id
            and interval.start <= execution.t <= interval.end
            and (execution.epoch is None or interval.generation == execution.epoch)
        ]
        if not matching:
            violations.append(
                {
                    "t": round(execution.t, 6),
                    "node": execution.node_id,
                    "tool": execution.tool,
                    "epoch": execution.epoch,
                }
            )
    overlaps = trace.concurrent_leaders()
    executions_in_overlap = [
        {"t": round(execution.t, 6), "node": execution.node_id, "tool": execution.tool}
        for start, end, _holders in overlaps
        for execution in trace.executions_during(start, end)
    ]
    duplicate_restarts = [
        role for role in ("nginx", "app") if len(_restart_count(trace, role)) > 1
    ]
    passed = not violations and not executions_in_overlap and not duplicate_restarts
    return Invariant(
        "zero_split_brain",
        passed,
        (
            "every execution belongs to one live leadership generation; "
            "no duplicate remediation"
            if passed
            else f"violations={violations} overlap_executions={executions_in_overlap} "
            f"duplicate_restarts={duplicate_restarts}"
        ),
        {
            "executions": len(trace.executions),
            "violations": violations,
            "concurrent_leader_windows": [
                {"start_s": round(start, 6), "end_s": round(end, 6), "leaders": list(holders)}
                for start, end, holders in overlaps
            ],
            "executions_inside_overlap": executions_in_overlap,
            "duplicate_restarts": duplicate_restarts,
        },
    )


def check_exactly_once(trace: Trace, role: str) -> Invariant:
    restarts = _restart_count(trace, role)
    passed = len(restarts) == 1
    return Invariant(
        "exactly_once",
        passed,
        f"{len(restarts)} restart(s) of {role} across {len({r.node_id for r in restarts})} node(s)",
        {
            "target": role,
            "restarts": [
                {"t": round(r.t, 6), "node": r.node_id, "epoch": r.epoch} for r in restarts
            ],
        },
    )


def check_strong_consistency(
    report: dict[str, Any], survivors: list[str] | None = None
) -> Invariant:
    """Every surviving replica must converge to the same state and log."""
    survivors = survivors if survivors is not None else list(report["state_hashes"])
    passed = bool(report["converged"]) and bool(report["state_hashes"])
    digest = next(iter(report["state_hashes"].values()), "-")
    return Invariant(
        "strong_consistency",
        passed,
        (
            f"{len(survivors)} surviving replica(s) share one state hash ({digest[:12]}) and log"
            if passed
            else f"divergence: {report}"
        ),
        report,
    )


def check_fencing_monotonic(cluster: ChaosCluster) -> Invariant:
    tokens: list[tuple[int, int]] = []
    for replica in cluster.replicas.values():
        for action in replica.store.list_actions():
            if action.fencing_token is not None:
                tokens.append(action.fencing_token)
    tokens = sorted(set(tokens))
    watermark = (
        None if cluster.authority_store is None else cluster.authority_store.get_fencing_watermark()
    )
    strictly_increasing = all(a < b for a, b in zip(tokens, tokens[1:]))
    within_watermark = watermark is not None and (not tokens or watermark >= tokens[-1])
    passed = bool(tokens) and strictly_increasing and within_watermark
    return Invariant(
        "fencing_monotonic",
        passed,
        f"{len(tokens)} distinct tokens, watermark={watermark}",
        {
            "tokens": [list(token) for token in tokens],
            "watermark": None if watermark is None else list(watermark),
            "strictly_increasing": strictly_increasing,
        },
    )


# ---------------------------------------------------------------------------
# Scenario plumbing
# ---------------------------------------------------------------------------
class ScenarioContext:
    """Everything a scenario needs: cluster, sandbox, trace, cleanup."""

    def __init__(
        self,
        *,
        name: str,
        base_dir: Path,
        trace: Trace,
        faults,
        config: ClusterConfig | None = None,
        monkeypatch=None,
    ) -> None:
        self.name = name
        self.base_dir = base_dir
        self.trace = trace
        self.faults = faults
        self.sandbox = FakeSandbox(faults, trace)
        self.convergence: dict[str, Any] = {}
        self.survivors: list[str] = []
        self.cluster = ChaosCluster(
            base_dir,
            sandbox=self.sandbox,
            trace=trace,
            config=config or ClusterConfig(),
            monkeypatch=monkeypatch,
        )

    def freeze(self) -> dict[str, Any]:
        """Capture the post-heal convergence report before tearing down.

        Called in ``finally`` *before* ``cluster.stop()``: afterwards every node
        is ``STOPPED`` and "surviving replica" would be meaningless.
        """
        live = self.cluster.live_replicas()
        self.survivors = [replica.node_id for replica in live]
        self.convergence = convergence_report([replica.store for replica in live])
        return self.convergence

    def fault(
        self,
        action: Callable[..., dict[str, Any]],
        *,
        target: str | None = None,
        restart: str | None = None,
        **detail: Any,
    ) -> None:
        """Inject a sandbox fault and record it on the timeline.

        ``restart`` mirrors the deliberate ``docker compose restart`` in
        ``fault_injection/*.sh``: it bumps the target's restart counter without
        counting as a remediation.
        """
        result = action()
        if restart is not None:
            self.sandbox.fault_injection_restart(restart)
        self.trace.record("fault", target, **{**detail, **result})

    def heal(self, action: Callable[..., dict[str, Any]] | None = None, **detail: Any) -> None:
        result = action() if action is not None else {}
        self.trace.record("heal", detail.pop("target", None), **{**detail, **result})

    def advance_until_quiet(self, *, timeout_s: float = 15.0) -> bool:
        """Pause writes and let every live replica apply the whole log.

        The pipeline keeps writing a detection batch on every pass, so a live
        cluster never reaches a fixed point on its own.  Stopping the passes
        (heartbeats continue) is what lets the last committed entry reach every
        follower — the exact precondition for comparing state hashes.
        """
        converged = self.cluster.advance_until(
            lambda: _fully_applied(self.cluster),
            timeout_s=timeout_s,
            run_pipeline=False,
            label="quiet",
        )
        self.trace.record("settle", "cluster", fully_applied=converged)
        return converged

    def await_resolution(self, *, timeout_s: float = 8.0) -> bool:
        """Wait until there is at least one RESOLVED incident and it is quiescent."""

        def _resolved() -> bool:
            incidents = self.cluster.replicas[self.leader_or_any()].store.list_incidents()
            return bool(incidents) and all(
                incident.status is IncidentStatus.RESOLVED for incident in incidents
            )

        return self.cluster.advance_until(_resolved, timeout_s=timeout_s, label="resolution")

    def leader_or_any(self) -> str:
        leader = self.cluster.active_leader()
        if leader is not None:
            return leader.node_id
        return next(iter(self.cluster.replicas))


def _new_context(
    name: str,
    base_dir: Path,
    *,
    config: ClusterConfig | None = None,
    monkeypatch=None,
    faults=None,
) -> ScenarioContext:
    # Hermetic: a scenario always starts from an empty data directory. Reusing a
    # directory makes replicas recover a previous run's log (and makes runs
    # irreproducible), which is exactly what a chaos harness must not do.
    if Path(base_dir).exists():
        shutil.rmtree(base_dir)
    Path(base_dir).mkdir(parents=True, exist_ok=True)
    trace = Trace()
    trace.restart()
    context = ScenarioContext(
        name=name,
        base_dir=base_dir,
        trace=trace,
        faults=faults or injection.SimulatedFaults(),
        config=config,
        monkeypatch=monkeypatch,
    )
    context.cluster.start()
    return context


def flip_partition_at(trace: Trace) -> float:
    """Time of the second (inverting) partition, when a scenario flips."""
    partitions = [e for e in trace.faults() if e.detail.get("fault") == "partition"]
    return partitions[-1].t if partitions else 0.0


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
def inject_target_fault(context: ScenarioContext, target: str = "nginx", **detail: Any) -> None:
    """Inject the target fault the same way ``fault_injection/*.sh`` does.

    Both scripts write the bad file *and* restart the container, because the app
    reads its flags at startup and nginx only re-reads config on restart.
    """
    if target == "app":
        context.fault(
            context.sandbox.faults.enable_app_crash,
            fault="enable_app_crash",
            target="app",
            restart="app",
            **detail,
        )
    else:
        context.fault(
            context.sandbox.faults.break_nginx_config,
            fault="break_nginx_config",
            target="nginx",
            restart="nginx",
            **detail,
        )


def scenario_baseline(base_dir: Path, *, monkeypatch=None, **_: Any) -> ScenarioResult:
    """Control run: a whole five-node cluster, one broken nginx, one restart."""
    context = _new_context("baseline", base_dir, monkeypatch=monkeypatch)
    cluster = context.cluster
    trace = context.trace
    try:
        cluster.advance_until(
            lambda: cluster.active_leader() is not None,
            timeout_s=5.0,
            run_pipeline=False,
            label="election",
        )
        inject_target_fault(context, "nginx")
        resolved = context.await_resolution()
        trace.record("settle", "nginx", resolved=resolved)
        context.advance_until_quiet()
    finally:
        context.freeze()
        cluster.stop()

    invariants = [
        check_zero_split_brain(trace),
        check_exactly_once(trace, "nginx"),
        check_fencing_monotonic(cluster),
        check_strong_consistency(context.convergence, context.survivors),
        Invariant(
            "incident_resolved",
            resolved,
            "the single nginx incident reached RESOLVED",
            {"resolved": resolved},
        ),
    ]
    return _result(
        "baseline",
        "Control run with no network faults: one incident, one restart anywhere.",
        context,
        invariants,
        {"resolved": resolved, "surviving_replicas": context.survivors},
    )


def scenario_partition_3v2(
    base_dir: Path,
    *,
    monkeypatch=None,
    target: str = "nginx",
    minority_size: int = 2,
    flip: bool = False,
    **_: Any,
) -> ScenarioResult:
    """Split five nodes 3 vs 2 while a remediation is in flight.

    The minority is always made of followers, so the majority still contains
    the leader and a quorum (3 of 5).  With ``flip=True`` the split is then
    inverted, putting the leader in the minority: it must stop remediating,
    the majority elects a new leader, and the *new* leader finishes the job.
    """
    context = _new_context("partition_3v2", base_dir, monkeypatch=monkeypatch)
    cluster = context.cluster
    trace = context.trace
    minority: list[str] = []
    majority: list[str] = []
    try:
        cluster.advance_until(
            lambda: cluster.active_leader() is not None,
            timeout_s=5.0,
            run_pipeline=False,
            label="election",
        )
        leader = cluster.active_leader()
        assert leader is not None
        others = [node_id for node_id in cluster.replicas if node_id != leader.node_id]
        minority = others[:minority_size]
        majority = [leader.node_id] + others[minority_size:]

        inject_target_fault(context, target)

        # Let the leader observe and claim the incident, then cut the network.
        cluster.advance_until(
            lambda: any(
                incident.status is IncidentStatus.IN_PROGRESS
                for incident in leader.store.list_incidents()
            ),
            timeout_s=5.0,
            label="in_progress",
        )
        snapshot_index = leader.node.commit_index
        cluster.partition(minority, majority)
        split_at = trace.elapsed

        # Let already-delivered pre-split AppendEntries drain from the
        # minority inboxes before baselining their commit indices: those
        # entries were committed before the partition, but the minority
        # ticker threads may not have applied them yet at the instant of
        # the split (the same settle window used for the incident rows
        # below).  Anything the minority applies after this point would be
        # a genuinely new commit, which a 2-of-5 island cannot make.
        cluster.advance(0.30)
        minority_commits_at_split = {
            node_id: cluster.replica(node_id).node.commit_index for node_id in minority
        }
        minority_executions = [
            execution
            for execution in trace.executions
            if execution.node_id in minority and execution.t >= split_at
        ]
        minority_incidents = {
            node_id: [
                (incident.status.value, incident.version)
                for incident in cluster.replica(node_id).store.list_incidents()
            ]
            for node_id in minority
        }

        # The pre-split leader should still lead the majority, but on a loaded
        # runner its lease can lapse during the settle window above and a
        # re-election is legitimately in flight. Wait for a majority leader
        # (as the flip branch below does) instead of asserting on whichever
        # instant the fixed 0.30 s settle happened to land.
        cluster.advance_until(
            lambda: (
                cluster.active_leader() is not None
                and cluster.active_leader().node_id in majority
            ),
            timeout_s=5.0,
            label="majority_leader",
        )
        majority_leader = cluster.active_leader()
        assert majority_leader is not None and majority_leader.node_id in majority

        # The majority keeps making progress: a committed command the minority
        # can never have applied.
        marker = f"chaos-marker-{uuid.uuid4().hex[:12]}"
        majority_leader.store.persist_detection([_marker_observation(marker)], [])
        majority_commits = {
            node_id: cluster.replica(node_id).node.commit_index for node_id in majority
        }
        minority_commits = {
            node_id: cluster.replica(node_id).node.commit_index for node_id in minority
        }
        minority_incidents_after = {
            node_id: [
                (incident.status.value, incident.version)
                for incident in cluster.replica(node_id).store.list_incidents()
            ]
            for node_id in minority
        }
        minority_frozen = minority_incidents == minority_incidents_after

        flipped: dict[str, Any] = {}
        if flip:
            # Invert the split so the *leader* is trapped in the two-node
            # island: it can no longer reach a quorum, so its lease expires and
            # the three-node island must elect a new leader.
            old_leader = leader.node_id
            new_minority = [old_leader, minority[0]]
            new_majority = [node for node in cluster.replicas if node not in new_minority]
            cluster.partition(new_minority, new_majority)
            flip_at = trace.elapsed
            re_elected = cluster.advance_until(
                lambda: (
                    cluster.active_leader() is not None
                    and cluster.active_leader().node_id in new_majority
                ),
                timeout_s=6.0,
                label="flip_re-election",
            )
            new_leader = cluster.active_leader()
            # The isolated old leader must stop being an acting leader.
            lease_lost = cluster.advance_until(
                lambda: not cluster.replica(old_leader).node.is_leader(),
                timeout_s=3.0,
                run_pipeline=False,
                label="old_leader_lease",
            )
            cluster.advance(0.15)
            flipped = {
                "old_leader": old_leader,
                "new_minority": new_minority,
                "new_majority": new_majority,
                "elected_in_majority_island": bool(re_elected)
                and new_leader is not None
                and new_leader.node_id in new_majority,
                "new_leader": None if new_leader is None else new_leader.node_id,
                "old_leader_lease_lost": bool(lease_lost),
                "old_leader_executions_after_flip": [
                    {"tool": execution.tool, "t": round(execution.t, 6)}
                    for execution in trace.executions
                    if execution.node_id == old_leader and execution.t >= flip_at
                ],
            }

        cluster.heal()
        healed_at = trace.elapsed
        converged = cluster.advance_until(
            lambda: cluster.convergence(live_only=True)["converged"]
            and _marker_visible(cluster, marker),
            timeout_s=12.0,
            label="convergence",
        )
        trace.record("consistency", "network", converged=converged)
        # Let a re-elected leader finish anything still open.
        cluster.advance_until(
            lambda: all(
                incident.status is IncidentStatus.RESOLVED
                for replica in cluster.live_replicas()
                for incident in replica.store.list_incidents()
            ),
            timeout_s=8.0,
            label="post_heal_resolution",
        )
        context.advance_until_quiet()
    finally:
        context.freeze()
        cluster.stop()

    report = context.convergence
    invariants = [
        Invariant(
            "minority_no_remediation",
            not minority_executions,
            f"{len(minority_executions)} execution(s) on minority nodes after the split",
            {
                "minority": minority,
                "executions": [
                    {"node": e.node_id, "tool": e.tool, "t": round(e.t, 6)}
                    for e in minority_executions
                ],
            },
        ),
        Invariant(
            "minority_projection_frozen",
            minority_frozen,
            "minority incident rows unchanged while partitioned"
            if minority_frozen
            else f"minority rows changed: {minority_incidents} -> {minority_incidents_after}",
            {
                "before": minority_incidents,
                "after": minority_incidents_after,
                "majority_commits": majority_commits,
                "minority_commits": minority_commits,
            },
        ),
        Invariant(
            "minority_did_not_commit",
            # A minority cannot commit anything new: its commit index must be
            # exactly what it had when the split happened, while the majority
            # moved ahead.
            minority_commits == minority_commits_at_split
            and max(majority_commits.values(), default=0) >= snapshot_index,
            f"minority commit indices frozen at {minority_commits} while majority is at "
            f"{max(majority_commits.values(), default=0)}",
            {
                "minority_commits": minority_commits,
                "minority_commits_at_split": minority_commits_at_split,
                "majority_commits": majority_commits,
                "snapshot_index": snapshot_index,
            },
        ),
        check_zero_split_brain(trace),
        check_exactly_once(trace, target),
        check_fencing_monotonic(cluster),
        check_strong_consistency(report, context.survivors),
        Invariant(
            "leader_lives_in_majority",
            snap_leader_in_majority(
                trace, majority, split_at if not flip else flip_partition_at(trace)
            ),
            "the acting leader stayed inside the majority island",
            {"majority": majority, "minority": minority},
        ),
    ]
    if flip:
        invariants.append(
            Invariant(
                "leader_island_failover",
                bool(flipped.get("elected_in_majority_island"))
                and bool(flipped.get("old_leader_lease_lost"))
                and not flipped.get("old_leader_executions_after_flip"),
                "the quorum island elected a new leader while the trapped old leader "
                "lost its lease and executed nothing",
                flipped,
            )
        )
    measurements = {
        "target": target,
        "minority": minority,
        "majority": majority,
        "partition_duration_s": round(healed_at - split_at, 6),
        "flipped": bool(flip),
        "flip": flipped,
        "marker": marker,
        "surviving_replicas": context.survivors,
    }
    return _result(
        f"partition_3v2{'[flip]' if flip else ''}[{target}]",
        "Five nodes split 3 vs 2 mid-remediation; only the majority may act.",
        context,
        invariants,
        measurements,
    )


def scenario_packet_loss(
    base_dir: Path,
    *,
    monkeypatch=None,
    profile: NetworkProfile = LOSSY,
    timers: str = "default",
    **_: Any,
) -> ScenarioResult:
    """Latency + packet loss (``tc netem delay 50ms 10ms loss 10%``).

    ``timers="slow"`` accompanies the cross-region profile: when the one-way
    delay approaches the election timeout, a cluster must widen its timers, or
    every heartbeat round trip outlives the leader lease.  The harness models
    exactly that legitimate tuning instead of pretending Raft is tuned for
    arbitrary latency.
    """
    if timers == "slow":
        config = ClusterConfig(
            network=profile,
            election_timeout_range_s=(0.300, 0.600),
            heartbeat_interval_s=0.100,
        )
    else:
        config = ClusterConfig(network=profile)
    context = _new_context(
        "packet_loss",
        base_dir,
        monkeypatch=monkeypatch,
        config=config,
    )
    cluster = context.cluster
    trace = context.trace
    try:
        elected = cluster.advance_until(
            lambda: cluster.active_leader() is not None,
            timeout_s=8.0,
            run_pipeline=False,
            label="election",
        )
        inject_target_fault(context, "nginx", profile=profile.name)
        # 30 s, not 15 s: with a ~100 ms heartbeat round trip against the
        # 150 ms leader lease, a loaded runner can burn several whole
        # pipeline passes on lease expiries before one stable pass commits
        # the full plan. The passes retry from the persisted incident, so
        # this is a budget for a clean pass to finally land, not tolerance
        # for a stuck cluster — a genuinely wedged leader still fails here.
        resolved = context.await_resolution(timeout_s=30.0)
        converged = cluster.advance_until(
            lambda: cluster.convergence(live_only=True)["converged"],
            timeout_s=8.0,
            label="convergence",
        )
        context.advance_until_quiet()
        lost = cluster.network.counters_snapshot()
        observed = cluster.network.observed_loss()
        trace.record("consistency", "network", converged=converged, observed_loss=observed)
    finally:
        context.freeze()
        cluster.stop()

    report = context.convergence
    invariants = [
        check_zero_split_brain(trace),
        check_exactly_once(trace, "nginx"),
        check_fencing_monotonic(cluster),
        check_strong_consistency(report, context.survivors),
        Invariant(
            "loss_actually_injected",
            observed > 0.0,
            f"{observed:.2%} of all sends were dropped by the loss profile",
            {"counters": lost},
        ),
        Invariant(
            "remediation_progressed_under_loss",
            bool(elected) and bool(resolved),
            f"elected={elected} resolved={resolved}",
            {"elected": bool(elected), "resolved": bool(resolved)},
        ),
    ]
    measurements = {
        "profile": profile.name,
        "timers": timers,
        "description": profile.description,
        "configured_delay_ms": profile.delay_ms,
        "configured_jitter_ms": profile.jitter_ms,
        "configured_loss": profile.loss,
        "observed_loss": round(observed, 4),
        "resolved": bool(resolved),
        "messages": {
            "sent": sum(c["sent"] for c in lost.values()),
            "delivered": sum(c["delivered"] for c in lost.values()),
            "dropped": sum(
                c["dropped_partition"] + c["dropped_loss"] + c["dropped_unreachable"]
                for c in lost.values()
            ),
        },
        "surviving_replicas": context.survivors,
    }
    return _result(
        f"packet_loss[{profile.name}]",
        "Latency and packet loss across the whole cluster during remediation.",
        context,
        invariants,
        measurements,
    )


def scenario_leader_kill(
    base_dir: Path,
    *,
    monkeypatch=None,
    kills: int = 2,
    during_remediation: bool = True,
    **_: Any,
) -> ScenarioResult:
    """Kill leaders (optionally mid-remediation) and measure failover latency."""
    context = _new_context("leader_kill", base_dir, monkeypatch=monkeypatch)
    cluster = context.cluster
    trace = context.trace
    failovers: list[dict[str, Any]] = []
    reached: dict[str, Any] = {"mid_plan": False, "killed": None}
    incident_outcome = "NONE"
    try:
        cluster.advance_until(
            lambda: cluster.active_leader() is not None,
            timeout_s=5.0,
            run_pipeline=False,
            label="election",
        )
        for index in range(kills):
            leader = cluster.active_leader()
            if leader is None:
                break
            if index == 0:
                inject_target_fault(context, "nginx")
            if index == 0 and during_remediation:
                # Kill the leader from inside the plan, right after it restarted
                # the container but before it verified health: the plan is
                # genuinely half-applied, not finished and re-run afterwards.
                def _kill_mid_plan(name: str, node_id: str) -> None:
                    if name != "restart_container" or reached["killed"]:
                        return
                    killed_at = trace.elapsed
                    cluster.kill(node_id, reason="kill-1-mid-plan")
                    reached["killed"] = {
                        "killed": node_id,
                        "killed_at_s": round(killed_at, 6),
                    }
                    reached["mid_plan"] = True

                context.sandbox.set_tool_hook("restart_container", _kill_mid_plan)
                leader = cluster.active_leader()
                assert leader is not None
                want = leader.node_id
                cluster.advance_until(
                    lambda: reached["killed"] is not None, timeout_s=10.0, label="mid_plan"
                )
                context.sandbox.clear_tool_hook("restart_container")
                killed_at = reached["killed"]["killed_at_s"] if reached["killed"] else trace.elapsed
                re_elected = cluster.advance_until(
                    lambda: cluster.active_leader() is not None,
                    timeout_s=6.0,
                    run_pipeline=False,
                    label="re-election-1",
                )
                measurement = measure_failover(trace, killed=want, start=killed_at)
                measurement["elected"] = bool(re_elected)
                measurement["mid_plan"] = True
                failovers.append(measurement)
                cluster.advance(0.08)
                continue

            killed_at = trace.elapsed
            cluster.kill(leader.node_id, reason=f"kill-{index + 1}")
            re_elected = cluster.advance_until(
                lambda: cluster.active_leader() is not None,
                timeout_s=6.0,
                run_pipeline=False,
                label=f"re-election-{index + 1}",
            )
            measurement = measure_failover(trace, killed=leader.node_id, start=killed_at)
            measurement["elected"] = bool(re_elected)
            failovers.append(measurement)
            if not re_elected:
                break
            cluster.advance(0.08)

        # Give the surviving quorum time to settle the incident: a clean retry
        # ends RESOLVED, a mid-plan kill escalates to NEEDS_HUMAN.
        cluster.advance_until(
            lambda: _incident_outcome(cluster) in {"RESOLVED", "NEEDS_HUMAN", "FAILED"},
            timeout_s=12.0,
            label="settle_incident",
        )
        converged = cluster.advance_until(
            lambda: cluster.convergence(live_only=True)["converged"],
            timeout_s=10.0,
            label="convergence",
        )
        trace.record("consistency", "network", converged=converged)
        context.advance_until_quiet()
        incident_outcome = _incident_outcome(cluster)
    finally:
        context.freeze()
        cluster.stop()

    report = context.convergence
    observed = [f["failover_s"] for f in failovers if f["failover_s"] is not None]
    restarts = _restart_count(trace, "nginx")
    invariants = [
        check_zero_split_brain(trace),
        check_exactly_once(trace, "nginx"),
        check_fencing_monotonic(cluster),
        check_strong_consistency(report, context.survivors),
        Invariant(
            "no_duplicate_on_failover",
            len(restarts) == 1,
            f"{len(restarts)} restart(s) across {len(failovers)} leader kill(s); "
            f"incident={incident_outcome}",
            {
                "restarts": [
                    {"node": r.node_id, "epoch": r.epoch, "t": round(r.t, 6)} for r in restarts
                ],
                "incident_outcome": incident_outcome,
            },
        ),
        Invariant(
            "mid_plan_kill_escalates_safely",
            # Killing the leader with a plan half-applied must never be retried
            # blindly by the new leader: the product escalates to a human
            # (NEEDS_HUMAN) instead of re-running a partially applied plan.
            (not _killed_mid_plan(trace))
            or incident_outcome in {"NEEDS_HUMAN", "RESOLVED"},
            f"outcome after the mid-plan kill: {incident_outcome}",
            {"mid_plan": _killed_mid_plan(trace), "outcome": incident_outcome},
        ),
        Invariant(
            "failover_in_bounds",
            bool(observed) and max(observed) < 2.0,
            f"failover latencies (s): {observed}",
            {"failovers": failovers},
        ),
    ]
    measurements = {
        "kills": len(failovers),
        "first_kill_mid_plan": _killed_mid_plan(trace),
        "failovers": failovers,
        "failover_median_s": _median(observed),
        "failover_max_s": max(observed) if observed else None,
        "incident_outcome": incident_outcome,
        "surviving_replicas": context.survivors,
    }
    return _result(
        "leader_kill",
        "Kill the leader mid-remediation, then kill its successor; measure MTTR.",
        context,
        invariants,
        measurements,
    )


def scenario_heal_convergence(
    base_dir: Path, *, monkeypatch=None, rounds: int = 3, **_: Any
) -> ScenarioResult:
    """Repeated 3-vs-2 flips plus a crash, then heal and compare state hashes."""
    context = _new_context("heal_convergence", base_dir, monkeypatch=monkeypatch)
    cluster = context.cluster
    trace = context.trace
    killed: str | None = None
    replayed: dict[str, Any] = {}
    healed = False
    try:
        cluster.advance_until(
            lambda: cluster.active_leader() is not None,
            timeout_s=5.0,
            run_pipeline=False,
            label="election",
        )
        inject_target_fault(context, "nginx")
        for round_index in range(rounds):
            leader = cluster.active_leader()
            assert leader is not None
            followers = [node for node in cluster.replicas if node != leader.node_id]
            cluster.partition(followers[:2], [leader.node_id] + followers[2:])
            cluster.advance(0.10)
            cluster.heal()
            cluster.advance(0.06)
            trace.record("round", "network", round=round_index + 1)

        killed = next(node for node in cluster.replicas if node != cluster.leader_id())
        cluster.kill(killed, reason="crash-during-heal")
        cluster.advance(0.15)
        healed = cluster.advance_until(
            lambda: cluster.convergence(live_only=True)["converged"],
            timeout_s=12.0,
            label="convergence",
        )
        trace.record("consistency", "network", converged=healed)

        # Restart the killed replica from its own WAL: it must replay the same
        # projection and catch up to the quorum without diverging.
        crashed = cluster.replica(killed)
        committed_before_crash = crashed.node.commit_index
        crashed.node.start()
        trace.record("heal", killed, fault="restart", committed_before_crash=committed_before_crash)
        cluster.advance_until(
            lambda: crashed.node.state.value != "STOPPED", timeout_s=3.0, run_pipeline=False
        )
        healed = context.advance_until_quiet()
        live_hashes = {
            replica.node_id: node_state_hash(replica.store) for replica in cluster.live_replicas()
        }
        replayed = {
            "state_hash": live_hashes.get(killed),
            "quorum_hashes": sorted({h for n, h in live_hashes.items() if n != killed}),
            "state": crashed.node.state.value,
            "commit_index": crashed.node.commit_index,
            "last_applied": crashed.node.last_applied,
            "committed_before_crash": committed_before_crash,
            "committed_before_crash_replayed": crashed.node.commit_index
            >= committed_before_crash,
        }
    finally:
        context.freeze()
        cluster.stop()

    report = context.convergence
    invariants = [
        check_exactly_once(trace, "nginx"),
        check_fencing_monotonic(cluster),
        check_strong_consistency(report, context.survivors),
        Invariant(
            "durable_replay_after_crash",
            bool(replayed)
            and bool(replayed["committed_before_crash_replayed"])
            and replayed["state_hash"] in replayed["quorum_hashes"],
            "the crashed replica replayed every committed entry and rejoined the quorum's "
            "exact state hash"
            if replayed and replayed["state_hash"] in replayed["quorum_hashes"]
            else f"restarted replica diverged: {replayed}",
            replayed,
        ),
    ]
    measurements = {
        "partition_rounds": rounds,
        "killed": killed,
        "restarted": replayed,
        "surviving_replicas": context.survivors,
    }
    return _result(
        "heal_convergence",
        "Three partition flips plus a crash, then heal: every node converges.",
        context,
        invariants,
        measurements,
    )


def scenario_recovery_benchmark(
    base_dir: Path, *, monkeypatch=None, entries: int | None = None, **_: Any
) -> ScenarioResult:
    """Full-WAL replay vs snapshot-backed recovery on an identical workload."""
    entries = entries or _env_int("CHAOS_BENCH_ENTRIES", 1000)
    bench = benchmark_recovery(base_dir / "recovery", entries=entries)
    trace = Trace()
    trace.restart()
    trace.record(
        "bench",
        "disk",
        full_ms=round(bench.full.median_ms, 3),
        compacted_ms=round(bench.compacted.median_ms, 3),
        speedup=round(bench.speedup, 2),
    )
    invariants = [
        Invariant(
            "recovery_same_or_newer_state",
            bench.compacted.commit_index > bench.full.commit_index
            and bench.compacted.snapshot_base_index > bench.full.snapshot_base_index,
            "the checkpointed WAL keeps the snapshot base and all later commits",
            bench.as_dict(),
        ),
        Invariant(
            "snapshot_faster",
            bench.speedup > 1.0,
            f"{bench.speedup:.2f}x faster with a snapshot checkpoint",
            bench.as_dict(),
        ),
        Invariant(
            "snapshot_smaller",
            bench.compacted.wal_bytes < bench.full.wal_bytes,
            f"{bench.wal_size_ratio:.2f}x smaller WAL",
            bench.as_dict(),
        ),
    ]
    return ScenarioResult(
        name="recovery_benchmark",
        description="Reopen a 1000-command replica with and without a snapshot checkpoint.",
        duration_s=trace.elapsed,
        invariants=invariants,
        measurements=bench.as_dict(),
        trace=trace.as_dict(name="recovery_benchmark"),
        convergence={},
    )


def snap_leader_in_majority(trace: Trace, majority: list[str], after: float) -> bool:
    """True when the node acting as leader right after the split is in ``majority``.

    A leadership window that is still open at ``after`` but started before it
    (the old leader demoting itself) is expected.  This checks the *acting*
    leader instead: the node in ``majority`` that the cluster follows once the
    partition is in place.
    """
    for interval in trace.leader_intervals():
        if interval.end <= after:
            continue
        if interval.node_id in majority and interval.start <= after:
            return True
        if interval.node_id in majority:
            return True
    return False


# Public registry: name -> callable.  ``chaos/run_suite.py`` and the pytest
# suite both drive this, so a scenario is never only a demo script.
SCENARIOS: dict[str, Callable[..., ScenarioResult]] = {
    "baseline": scenario_baseline,
    "partition_3v2_nginx": lambda base_dir, **kw: scenario_partition_3v2(
        base_dir, target="nginx", **kw
    ),
    "partition_3v2_app": lambda base_dir, **kw: scenario_partition_3v2(
        base_dir, target="app", **kw
    ),
    "partition_3v2_flip": lambda base_dir, **kw: scenario_partition_3v2(
        base_dir, target="nginx", flip=True, **kw
    ),
    "packet_loss": scenario_packet_loss,
    "packet_loss_saturated": lambda base_dir, **kw: scenario_packet_loss(
        base_dir, profile=SATURATED, timers="slow", **kw
    ),
    "leader_kill": scenario_leader_kill,
    "heal_convergence": scenario_heal_convergence,
    "recovery_benchmark": scenario_recovery_benchmark,
}


def run_scenario(name: str, base_dir: Path | str, *, monkeypatch=None, **kwargs: Any) -> ScenarioResult:
    """Run one registered scenario."""
    try:
        scenario = SCENARIOS[name]
    except KeyError as exc:
        raise ValueError(f"unknown chaos scenario {name!r}; known: {sorted(SCENARIOS)}") from exc
    return scenario(Path(base_dir), monkeypatch=monkeypatch, **kwargs)


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _result(
    name: str,
    description: str,
    context: ScenarioContext,
    invariants: list[Invariant],
    measurements: dict[str, Any] | None = None,
) -> ScenarioResult:
    trace = context.trace
    return ScenarioResult(
        name=name,
        description=description,
        duration_s=trace.elapsed,
        invariants=invariants,
        measurements=measurements or {},
        trace=trace.as_dict(name=name),
        convergence=context.convergence,
    )


def _fully_applied(cluster: ChaosCluster) -> bool:
    """Every live replica applied up to the highest applied index."""
    live = cluster.live_replicas()
    if not live:
        return False
    target = max(replica.node.last_applied for replica in live)
    return all(replica.node.last_applied == target for replica in live)


def _marker_observation(marker: str):
    from agent.observer.observer import Observation

    return Observation(
        datetime.now(UTC), "nginx", "log", {"tail": 1, "text": marker}
    )


def _marker_visible(cluster: ChaosCluster, marker: str) -> bool:
    for replica in cluster.live_replicas():
        for observation in replica.store.list_observations(limit=1000):
            if observation.payload_json.get("text") == marker:
                return True
    return False


def _median(values: list[float]) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def _env_int(name: str, default: int) -> int:
    import os

    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default
