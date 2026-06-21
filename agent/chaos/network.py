"""Scriptable network fault model for Raft clusters.

:class:`NetworkModel` implements the small transport protocol used by
:class:`agent.raft.node.RaftNode` (``register`` / ``unregister`` / ``request`` /
``deliver`` / ``drain``) and adds what a real network can do and an in-memory
bus cannot:

* **partition groups** — a cluster split into several fully connected islands
  (e.g. 3 vs 2 across a five-node cluster).  Nodes in different groups cannot
  exchange messages in either direction.
* **directional latency** — ``delay_ms`` per ``(source, target)``; messages are
  held in a time-ordered queue and released by :meth:`NetworkModel.run_until`.
* **packet loss** — ``loss`` in ``[0, 1)``, deterministic for a given seed.
* **message counters** — sent/delivered/dropped per node, so the harness can
  report the *drop fraction* that was actually experienced rather than the
  configured one.

The model is driven with explicit wall-clock stepping (:meth:`pump`), which
keeps a 5-node cluster with 10% loss reproducible in CI: the same seed and the
same step sequence produce the same drops, elections and log indices.
"""

from __future__ import annotations

import heapq
import random
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from agent.raft.messages import (
    Envelope,
    RaftMessage,
    RaftRequest,
    RaftResponse,
)
from agent.raft.transport import handle_request

if TYPE_CHECKING:  # pragma: no cover - typing only
    from agent.raft.node import RaftNode


@dataclass(frozen=True)
class NetworkProfile:
    """One named set of network conditions."""

    name: str
    delay_ms: float = 0.0
    jitter_ms: float = 0.0
    loss: float = 0.0
    description: str = ""

    def __post_init__(self) -> None:
        if self.delay_ms < 0 or self.jitter_ms < 0:
            raise ValueError("latency must be non-negative")
        if not 0.0 <= self.loss < 1.0:
            raise ValueError("loss must be in [0, 1)")


# Profiles that map 1:1 to the tc netem commands in chaos/netem.sh.
CLEAN = NetworkProfile("clean", description="no injected network faults")
LOSSY = NetworkProfile(
    "lossy",
    delay_ms=50,
    jitter_ms=10,
    loss=0.10,
    description="tc netem delay 50ms 10ms loss 10%",
)
SATURATED = NetworkProfile(
    "saturated",
    delay_ms=60,
    jitter_ms=15,
    loss=0.05,
    description="tc netem delay 60ms 15ms loss 5% (cross-region, slow timers)",
)


@dataclass
class LinkCounters:
    """Per-link message accounting for the report."""

    sent: int = 0
    delivered: int = 0
    dropped_partition: int = 0
    dropped_loss: int = 0
    dropped_unreachable: int = 0

    @property
    def drops(self) -> int:
        return self.dropped_partition + self.dropped_loss + self.dropped_unreachable

    @property
    def observed_loss(self) -> float:
        attempted = self.sent
        if not attempted:
            return 0.0
        return self.dropped_loss / attempted

    def as_dict(self) -> dict[str, int | float]:
        return {
            "sent": self.sent,
            "delivered": self.delivered,
            "dropped_partition": self.dropped_partition,
            "dropped_loss": self.dropped_loss,
            "dropped_unreachable": self.dropped_unreachable,
            "observed_loss": round(self.observed_loss, 4),
        }


@dataclass(order=True)
class _Scheduled:
    due: float
    seq: int
    src: str = field(compare=False)
    dst: str = field(compare=False)
    message: RaftMessage = field(compare=False)


class NetworkModel:
    """A partitioned, latency- and loss-aware message bus for Raft nodes."""

    def __init__(
        self,
        *,
        profile: NetworkProfile = CLEAN,
        seed: int = 0,
        clock=None,
    ) -> None:
        import time as _time

        self._clock = clock or _time.monotonic
        self.profile = profile
        self._rng = random.Random(seed)
        self._nodes: dict[str, RaftNode] = {}
        self._inboxes: dict[str, deque[Envelope]] = {}
        self._queue: list[_Scheduled] = []
        self._seq = 0
        # Partition state: group name per node.  Nodes without an entry (or in
        # different groups) cannot reach each other.
        self._group: dict[str, str] = {}
        self.partitioned = False
        self.counters: dict[str, LinkCounters] = {}

    # -- membership ------------------------------------------------------
    def register(self, node: RaftNode) -> None:
        self._nodes[node.node_id] = node
        self._inboxes.setdefault(node.node_id, deque())
        self.counters.setdefault(node.node_id, LinkCounters())

    def unregister(self, node_id: str) -> None:
        self._nodes.pop(node_id, None)
        self._inboxes.pop(node_id, None)
        self._group.pop(node_id, None)

    @property
    def node_ids(self) -> list[str]:
        return sorted(self._nodes)

    # -- fault injection -------------------------------------------------
    def set_profile(self, profile: NetworkProfile) -> None:
        self.profile = profile

    def clear_queue(self) -> None:
        """Drop messages still in flight (used when a partition heals)."""
        self._queue.clear()

    def partition(self, groups: dict[str, str] | list[list[str]]) -> dict[str, str]:
        """Split the cluster into islands.

        ``{"a": "minority", "b": "majority", ...}`` or ``[["a"], ["b", "c"]]``.
        Nodes not listed fall back into a single ``default`` group.
        """
        if isinstance(groups, list):
            mapping: dict[str, str] = {}
            for index, members in enumerate(groups):
                for member in members:
                    mapping[member] = f"g{index}"
        else:
            mapping = dict(groups)
        self._group = mapping
        self.partitioned = True
        return dict(self._group)

    def split(self, minority: list[str], majority: list[str]) -> dict[str, str]:
        """Convenience wrapper for the 3-vs-2 chaos scenario."""
        return self.partition([minority, majority])

    def heal(self) -> None:
        self._group.clear()
        self.partitioned = False
        self.clear_queue()

    def group_of(self, node_id: str) -> str:
        return self._group.get(node_id, "default")

    def reachable(self, source_id: str, target_id: str) -> bool:
        if source_id == target_id:
            return False
        if target_id not in self._nodes:
            return False
        return self.group_of(source_id) == self.group_of(target_id)

    # -- Transport protocol ----------------------------------------------
    def request(
        self, source_id: str, target_id: str, message: RaftRequest
    ) -> RaftResponse | None:
        """Send an RPC.

        Mirrors the gRPC transport in the one way that matters for timing: a
        delayed or lossy link does **not** produce a synchronous answer.  The
        response arrives through :meth:`drain` after the latency elapses (and
        is dropped with the same probability).
        """
        counters = self.counters.setdefault(source_id, LinkCounters())
        counters.sent += 1
        if not self.reachable(source_id, target_id):
            counters.dropped_partition += 1
            return None
        node = self._nodes.get(target_id)
        if node is None:  # pragma: no cover - defensive
            counters.dropped_unreachable += 1
            return None
        if self.profile.delay_ms <= 0 and self.profile.loss <= 0:
            counters.delivered += 1
            self.counters.setdefault(target_id, LinkCounters())
            return handle_request(node, message)
        if self.profile.loss and self._rng.random() < self.profile.loss:
            counters.dropped_loss += 1
            return None
        self._schedule(source_id, target_id, message)
        return None

    def deliver(self, source_id: str, target_id: str, message: RaftMessage) -> bool:
        counters = self.counters.setdefault(source_id, LinkCounters())
        counters.sent += 1
        if not self.reachable(source_id, target_id):
            counters.dropped_partition += 1
            return False
        if self.profile.loss and self._rng.random() < self.profile.loss:
            counters.dropped_loss += 1
            return False
        self._schedule(source_id, target_id, message)
        return True

    def drain(self, node_id: str) -> list[Envelope]:
        inbox = self._inboxes.get(node_id)
        if not inbox:
            return []
        drained = list(inbox)
        inbox.clear()
        return drained

    def pending(self, node_id: str) -> int:
        return len(self._inboxes.get(node_id, ()))

    def in_flight(self) -> int:
        return len(self._queue)

    # -- driving the clock ------------------------------------------------
    def pump(self, until: float) -> None:
        """Deliver everything due by ``until`` (monotonic seconds)."""
        while self._queue and self._queue[0].due <= until:
            item = heapq.heappop(self._queue)
            inbox = self._inboxes.get(item.dst)
            if inbox is None:  # node crashed
                continue
            if not self.reachable(item.src, item.dst):
                # In-flight message from a link that was just severed.
                self.counters.setdefault(item.src, LinkCounters()).dropped_partition += 1
                continue
            self.counters.setdefault(item.src, LinkCounters()).delivered += 1
            inbox.append(Envelope(src=item.src, message=item.message))

    def run_until(self, deadline: float, *, tick_s: float = 0.002, on_step=None) -> None:
        """Drive the model (and, via ``on_step``, the cluster) until ``deadline``."""
        while True:
            now = self._clock()
            if now >= deadline:
                break
            self.pump(now)
            if on_step is not None:
                on_step()
            if now + tick_s >= deadline:
                break
            # Busy-wait-free stepping: short sleeps keep wall-clock timing
            # meaningful without burning a core.
            import time as _time

            _time.sleep(min(tick_s, max(0.0, deadline - now)))

    # -- internals -------------------------------------------------------
    def _schedule(self, source_id: str, target_id: str, message: RaftMessage) -> None:
        now = self._clock()
        delay = self.profile.delay_ms / 1000.0
        if self.profile.jitter_ms:
            delay += self._rng.uniform(0, self.profile.jitter_ms) / 1000.0
        self._seq += 1
        heapq.heappush(
            self._queue,
            _Scheduled(now + delay, self._seq, source_id, target_id, message),
        )

    def counters_snapshot(self) -> dict[str, dict[str, int | float]]:
        return {node: counters.as_dict() for node, counters in sorted(self.counters.items())}

    def observed_loss(self) -> float:
        """Drops caused by the loss profile, over all attempted sends."""
        attempted = sum(counter.sent for counter in self.counters.values())
        dropped = sum(counter.dropped_loss for counter in self.counters.values())
        if not attempted:
            return 0.0
        return dropped / attempted
