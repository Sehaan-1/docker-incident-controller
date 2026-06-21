"""Deterministic, queryable fault/leadership timeline for chaos runs.

Every injected fault, leadership change and remediation is recorded as a
:class:`TraceEvent` with a monotonic timestamp.  Keeping the timeline explicit
(rather than scraping log lines) is what makes the report's numbers
reproducible: ``Trace.leader_intervals()`` yields the exact windows in which
each node considered itself the active leader, ``Trace.concurrent_leaders()``
finds overlaps, and ``Trace.executions_during()`` proves no remediation ran in
an overlapping window.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field


@dataclass(frozen=True)
class TraceEvent:
    """One timestamped fact about a chaos run."""

    t: float
    """Seconds since the start of the scenario."""

    kind: str
    """``leader``, ``fault``, ``heal``, ``remediation``, ``bench``, ..."""

    target: str | None
    """Node / container / component the event is about."""

    detail: dict[str, object] = field(default_factory=dict)

    def as_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class LeadInterval:
    """Half-open window ``[start, end)`` in which ``node_id`` held leadership."""

    node_id: str
    term: int
    generation: int
    start: float
    end: float

    @property
    def duration_s(self) -> float:
        return self.end - self.start


@dataclass(frozen=True)
class Execution:
    """One tool invocation recorded by the harness's tool shims."""

    t: float
    node_id: str
    tool: str
    incident_id: str | None = None
    epoch: int | None = None
    """Leadership generation of the executing node, when known."""


class Trace:
    """Ordered event log with helpers for the invariants in the chaos report."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._start: float | None = None
        self.events: list[TraceEvent] = []
        self.executions: list[Execution] = []

    # -- writing ---------------------------------------------------------
    def restart(self) -> None:
        self._start = self._clock()
        self.events.clear()
        self.executions.clear()

    @property
    def elapsed(self) -> float:
        if self._start is None:
            return 0.0
        return self._clock() - self._start

    def record(self, kind: str, target: str | None = None, **detail: object) -> TraceEvent:
        if self._start is None:
            self._start = self._clock()
        event = TraceEvent(t=self.elapsed, kind=kind, target=target, detail=detail)
        self.events.append(event)
        return event

    def record_execution(
        self,
        node_id: str,
        tool: str,
        *,
        incident_id: str | None = None,
        epoch: int | None = None,
    ) -> Execution:
        if self._start is None:
            self._start = self._clock()
        execution = Execution(self.elapsed, node_id, tool, incident_id, epoch)
        self.executions.append(execution)
        return execution

    # -- querying --------------------------------------------------------
    def of_kind(self, kind: str) -> list[TraceEvent]:
        return [event for event in self.events if event.kind == kind]

    def faults(self) -> list[TraceEvent]:
        return self.of_kind("fault")

    def healings(self) -> list[TraceEvent]:
        return self.of_kind("heal")

    def leader_transitions(self) -> list[TraceEvent]:
        return self.of_kind("leader")

    def leader_intervals(self, *, end: float | None = None) -> list[LeadInterval]:
        """Replay leadership events into ``(node, term, start, end)`` windows."""
        stop = self.elapsed if end is None else end
        active: dict[str, tuple[int, float]] = {}
        intervals: list[LeadInterval] = []
        for event in self.leader_transitions():
            node = event.target or "?"
            acquiring = bool(event.detail.get("is_leader"))
            term = int(event.detail.get("term", 0))
            generation = int(event.detail.get("generation", 0))
            if acquiring:
                if node in active:  # pragma: no cover - defensive
                    start_term, start_generation, start = active.pop(node)
                    intervals.append(
                        LeadInterval(node, start_term, start_generation, start, event.t)
                    )
                active[node] = (term, generation, event.t)
            elif node in active:
                start_term, start_generation, start = active.pop(node)
                intervals.append(
                    LeadInterval(node, start_term, start_generation, start, event.t)
                )
        for node, (start_term, start_generation, start) in active.items():
            intervals.append(LeadInterval(node, start_term, start_generation, start, stop))
        intervals.sort(key=lambda interval: interval.start)
        return intervals

    def concurrent_leaders(self) -> list[tuple[float, float, tuple[str, ...]]]:
        """Windows where more than one node *believed* it was leader.

        This is the split-brain surface: a partitioned ex-leader keeps
        ``state=LEADER`` until its lease expires, so overlap alone is not a
        safety violation — the lease and fencing token checks are what must
        stop the overlapping interval from producing duplicated actions.  The
        harness reports the overlap and separately proves nothing was executed
        inside it (see ``executions_during``).
        """
        intervals = self.leader_intervals()
        windows: list[tuple[float, float, tuple[str, ...]]] = []
        points = sorted({i.start for i in intervals} | {i.end for i in intervals})
        for start, end in zip(points, points[1:]):
            if end - start <= 1e-9:
                continue
            holders = tuple(
                sorted(i.node_id for i in intervals if i.start <= start and i.end >= end)
            )
            if len(holders) > 1:
                windows.append((start, end, holders))
        return windows

    def executions_during(self, start: float, end: float) -> list[Execution]:
        """Executed tool calls inside ``[start, end)``."""
        return [execution for execution in self.executions if start <= execution.t < end]

    def first_leader_after(self, after: float, *, exclude: str | None = None) -> TraceEvent | None:
        """First leadership-acquire event after ``after``, optionally excluding a node."""
        for event in self.leader_transitions():
            if event.t < after or not event.detail.get("is_leader"):
                continue
            if exclude is not None and event.target == exclude:
                continue
            return event
        return None

    # -- reporting -------------------------------------------------------
    def as_dict(self, *, name: str = "") -> dict[str, object]:
        return {
            "name": name,
            "duration_s": round(self.elapsed, 6),
            "events": [event.as_dict() for event in self.events],
            "executions": [
                {
                    "t": round(execution.t, 6),
                    "node": execution.node_id,
                    "tool": execution.tool,
                    "incident_id": execution.incident_id,
                    "epoch": execution.epoch,
                }
                for execution in self.executions
            ],
            "concurrent_leader_windows": [
                {"start_s": round(start, 6), "end_s": round(end, 6), "leaders": list(holders)}
                for start, end, holders in self.concurrent_leaders()
            ],
        }
