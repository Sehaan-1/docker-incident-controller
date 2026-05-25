"""In-process cluster harness used by tests and local experimentation.

``InProcessCluster`` wires N :class:`~agent.raft.node.RaftNode` instances onto a
single queued :class:`~agent.raft.transport.InProcessTransport`.  Nodes do not
start background threads by default: the test drives them with
:meth:`InProcessCluster.pump`, which calls ``RaftNode.tick()`` on every live node
in a fixed order.  Message delivery is therefore deterministic, and only the
wall-clock election timers need real time to pass.

Typical use::

    cluster = InProcessCluster(["n1", "n2", "n3"])
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    cluster.crash(leader.node_id)
    assert cluster.pump_until(lambda: cluster.leader() not in (None, leader))
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterable, Sequence

from agent.raft.messages import LogEntry
from agent.raft.node import RaftNode, RaftState
from agent.raft.transport import InProcessTransport


class InProcessCluster:
    """A deterministic, single-process Raft cluster."""

    def __init__(
        self,
        node_ids: Sequence[str] = ("n1", "n2", "n3"),
        *,
        transport: InProcessTransport | None = None,
        election_timeout_range: tuple[float, float] = (0.020, 0.045),
        heartbeat_interval_s: float = 0.005,
        tick_interval_s: float = 0.002,
        leader_lease_s: float | None = None,
        base_seed: int = 0,
        on_commit: Callable[[LogEntry], None] | None = None,
        autostart: bool = False,
    ) -> None:
        if len(node_ids) < 1:
            raise ValueError("a cluster needs at least one node")
        if len(set(node_ids)) != len(node_ids):
            raise ValueError("node ids must be unique")
        self.node_ids: tuple[str, ...] = tuple(node_ids)
        self.transport = transport or InProcessTransport(queued=True)
        self.nodes: dict[str, RaftNode] = {}

        for index, node_id in enumerate(node_ids):
            node = RaftNode(
                node_id,
                [peer for peer in self.node_ids if peer != node_id],
                self.transport,
                election_timeout_range=election_timeout_range,
                heartbeat_interval_s=heartbeat_interval_s,
                tick_interval_s=tick_interval_s,
                leader_lease_s=leader_lease_s,
                rng=random.Random(base_seed * 1_000 + index),
                on_commit=on_commit,
            )
            self.nodes[node_id] = node

        if autostart:
            for node in self.nodes.values():
                node.start()

    # ------------------------------------------------------------------
    # Driving the cluster
    # ------------------------------------------------------------------
    def live_nodes(self) -> list[RaftNode]:
        return [node for node in self.nodes.values() if node.state is not RaftState.STOPPED]

    def tick_all(self) -> None:
        for node in self.live_nodes():
            node.tick()

    def pump(self, duration_s: float = 0.05, sleep_s: float = 0.0005) -> None:
        """Tick every live node for ``duration_s`` seconds of wall-clock time."""
        deadline = time.monotonic() + duration_s
        while time.monotonic() < deadline:
            self.tick_all()
            time.sleep(sleep_s)

    def pump_until(
        self,
        predicate: Callable[[], bool],
        *,
        timeout_s: float = 5.0,
        sleep_s: float = 0.0005,
    ) -> bool:
        """Tick until ``predicate`` is true. Returns False on timeout."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            self.tick_all()
            if predicate():
                return True
            time.sleep(sleep_s)
        return bool(predicate())

    # ------------------------------------------------------------------
    # Leader introspection
    # ------------------------------------------------------------------
    def leaders(self) -> list[RaftNode]:
        return [node for node in self.nodes.values() if node.state is RaftState.LEADER]

    def leader(self) -> RaftNode | None:
        """Return the single node currently in the LEADER role, if any."""
        leaders = self.leaders()
        if not leaders:
            return None
        if len(leaders) > 1:  # pragma: no cover - safety net
            raise AssertionError(f"split brain detected: {[n.node_id for n in leaders]}")
        return leaders[0]

    def leader_id(self) -> str | None:
        node = self.leader()
        return node.node_id if node else None

    def wait_for_leader(
        self, *, exclude: Iterable[str] = (), timeout_s: float = 5.0
    ) -> RaftNode | None:
        excluded = set(exclude)
        found: dict[str, RaftNode] = {}

        def _found_new_leader() -> bool:
            node = self.leader()
            if node is None or node.node_id in excluded:
                return False
            found["node"] = node
            return True

        self.pump_until(_found_new_leader, timeout_s=timeout_s)
        return found.get("node")

    # ------------------------------------------------------------------
    # Failure injection
    # ------------------------------------------------------------------
    def crash(self, node_id: str) -> RaftNode:
        """Stop a node and remove it from the network (permanent crash).

        The remaining nodes keep the crashed node in their configured peer set,
        exactly like a real deployment: quorum maths still counts it, it just
        never answers again.
        """
        node = self.nodes.pop(node_id)
        node.stop()
        self.transport.unregister(node_id)
        return node

    def isolate(self, node_id: str) -> None:
        """Partition ``node_id`` away from every other node."""
        self.transport.isolate(node_id)

    def heal(self, node_id: str) -> None:
        self.transport.heal(node_id)

    def heal_all(self) -> None:
        self.transport.heal_all()

    def shutdown(self) -> None:
        for node in self.nodes.values():
            if node.state is not RaftState.STOPPED:
                node.stop()
        self.nodes.clear()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def quorum_size(self) -> int:
        return (len(self.node_ids) // 2) + 1

    def snapshot(self) -> list[dict[str, object]]:
        return [node.snapshot() for node in self.nodes.values()]

    def __enter__(self) -> InProcessCluster:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.shutdown()
