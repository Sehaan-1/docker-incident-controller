"""Transport abstraction for Raft RPCs plus an in-process implementation.

The Raft core (:mod:`agent.raft.node`) talks to peers through a very small
interface:

``request(source, target, message) -> response | None``
    Send a RequestVote/AppendEntries RPC.  Returning ``None`` means "no
    synchronous answer" — either the peer is unreachable or the transport is
    queued and the answer will arrive later through ``drain``.

``deliver(source, target, message)``
    Fire-and-forget enqueue (used for RPC responses in queued mode).

``drain(node_id)``
    Return everything queued for that node since the last call.

:class:`InProcessTransport` implements both a synchronous mode (handlers are
called inline) and a queued mode (messages sit in per-node inboxes until the
node is ticked), which makes cluster tests fully deterministic: no sleeps are
required for message delivery, only for wall-clock timers.

The production transport is :class:`agent.raft.grpc_transport.GrpcTransport`,
which is a thin wrapper over the protobuf stubs generated from
``proto/raft.proto``.
"""

from __future__ import annotations

import random
from collections import deque
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from agent.raft.messages import (
    InstallSnapshotRequest,
    AppendEntriesRequest,
    AppendEntriesResponse,
    Envelope,
    RaftMessage,
    RaftRequest,
    RaftResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from agent.raft.node import RaftNode


@runtime_checkable
class Transport(Protocol):
    """Minimal message bus required by :class:`agent.raft.node.RaftNode`."""

    def register(self, node: RaftNode) -> None:
        """Attach ``node`` so peers can address it."""

    def unregister(self, node_id: str) -> None:
        """Detach a node (crash simulation)."""

    def request(
        self, source_id: str, target_id: str, message: RaftRequest
    ) -> RaftResponse | None:
        """Send an RPC and return its response, if one is available now."""

    def deliver(self, source_id: str, target_id: str, message: RaftMessage) -> bool:
        """Queue a message for ``target_id``. Returns False when it was dropped."""

    def drain(self, node_id: str) -> list[Envelope]:
        """Return and clear everything queued for ``node_id``."""


def handle_request(node: RaftNode, message: RaftMessage) -> RaftResponse:
    """Dispatch an inbound RPC to the matching node handler."""
    if isinstance(message, RequestVoteRequest):
        return node.handle_request_vote(message)
    if isinstance(message, InstallSnapshotRequest):
        return node.handle_install_snapshot(message)
    if isinstance(message, AppendEntriesRequest):
        return node.handle_append_entries(message)
    raise TypeError(f"not a Raft request: {type(message).__name__}")


def dispatch_response(node: RaftNode, peer_id: str, message: RaftMessage) -> None:
    """Dispatch an inbound RPC response to the matching node handler."""
    if isinstance(message, RequestVoteResponse):
        node.handle_request_vote_response(peer_id, message)
        return
    if isinstance(message, AppendEntriesResponse):
        node.handle_append_entries_response(peer_id, message)
        return
    raise TypeError(f"not a Raft response: {type(message).__name__}")


class InProcessTransport:
    """In-memory message bus for in-process clusters and unit tests.

    Args:
        queued: when True (default) messages are placed in per-node inboxes and
            delivered on the next ``RaftNode.tick()``; when False the receiving
            node's handler is called inline and the response is returned.
        drop_rate: fraction of messages to drop, for lossy-network tests.
        rng: random source for ``drop_rate`` (seeded for determinism).
    """

    def __init__(
        self,
        *,
        queued: bool = True,
        drop_rate: float = 0.0,
        rng: random.Random | None = None,
    ) -> None:
        if not 0.0 <= drop_rate < 1.0:
            raise ValueError("drop_rate must be in [0, 1)")
        self.queued = queued
        self.drop_rate = drop_rate
        self._rng = rng or random.Random(0)
        self._nodes: dict[str, RaftNode] = {}
        self._inboxes: dict[str, deque[Envelope]] = {}
        self._isolated: set[str] = set()
        self.dropped = 0

    # -- membership -----------------------------------------------------
    def register(self, node: RaftNode) -> None:
        self._nodes[node.node_id] = node
        self._inboxes.setdefault(node.node_id, deque())

    def unregister(self, node_id: str) -> None:
        self._nodes.pop(node_id, None)
        self._inboxes.pop(node_id, None)
        self._isolated.discard(node_id)

    @property
    def node_ids(self) -> list[str]:
        return sorted(self._nodes)

    # -- failure injection ----------------------------------------------
    def isolate(self, node_id: str) -> None:
        """Simulate a network partition for a single node."""
        self._isolated.add(node_id)

    def heal(self, node_id: str) -> None:
        self._isolated.discard(node_id)

    def heal_all(self) -> None:
        self._isolated.clear()

    def is_isolated(self, node_id: str) -> bool:
        return node_id in self._isolated

    # -- Transport protocol --------------------------------------------
    def request(
        self, source_id: str, target_id: str, message: RaftRequest
    ) -> RaftResponse | None:
        if not self._can_reach(source_id, target_id):
            return None
        node = self._nodes.get(target_id)
        if node is None:
            return None
        if self.queued:
            self._inboxes[target_id].append(Envelope(src=source_id, message=message))
            return None
        return handle_request(node, message)

    def deliver(self, source_id: str, target_id: str, message: RaftMessage) -> bool:
        if not self._can_reach(source_id, target_id):
            return False
        inbox = self._inboxes.get(target_id)
        if inbox is None:
            return False
        inbox.append(Envelope(src=source_id, message=message))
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

    # -- internals ------------------------------------------------------
    def _can_reach(self, source_id: str, target_id: str) -> bool:
        if source_id == target_id:
            return False
        if source_id in self._isolated or target_id in self._isolated:
            return False
        if target_id not in self._nodes:
            return False
        if self.drop_rate and self._rng.random() < self.drop_rate:
            self.dropped += 1
            return False
        return True
