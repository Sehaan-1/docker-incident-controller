"""Leadership gates and remediation fences.

Two small abstractions connect the consensus layer to the remediation pipeline:

``LeadershipGate``
    Answers "may this process run a pipeline pass right now?".  The orchestrator
    consults it before every observe → detect → plan → execute pass, so only the
    elected Raft leader ever mutates incidents.

``RemediationFence``
    Issues the fencing token for a single remediation action.  The executor calls
    it immediately before each tool invocation.  A leader that lost an election
    (or whose lease expired) raises :class:`~agent.raft.fencing.NotLeaderError`
    instead of handing back a token, and a zombie leader from an older term is
    rejected by the shared authority with
    :class:`~agent.raft.fencing.StaleFencingToken`.
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

from agent.raft.fencing import (
    FencingAuthority,
    FencingToken,
    InMemoryFencingAuthority,
    NotLeaderError,
)
from agent.raft.node import RaftNode

logger = logging.getLogger("agent.raft.leadership")


@runtime_checkable
class LeadershipGate(Protocol):
    """Decides whether this process may drive the remediation pipeline."""

    def is_leader(self) -> bool:
        """Return True when this process currently owns the pipeline."""


class AlwaysLeader:
    """Gate for the legacy single-node deployment / unit tests."""

    def is_leader(self) -> bool:  # noqa: D102 - trivial
        return True


@dataclass
class RaftLeadershipGate:
    """Gate backed by a Raft node's lease-checked leadership."""

    node: RaftNode

    def is_leader(self) -> bool:  # noqa: D102 - trivial
        return self.node.is_leader()


@runtime_checkable
class RemediationFence(Protocol):
    """Issues a fencing token for one remediation action."""

    def authorize(
        self,
        *,
        incident_id: str | None = None,
        action_id: str | None = None,
        tool: str | None = None,
        step_index: int | None = None,
    ) -> FencingToken:
        """Return a token, or raise a :class:`FencingError` to abort the action."""


@dataclass
class RaftRemediationFence:
    """Fence that records every action in the Raft log before executing it.

    ``authorize`` appends an ``action`` command to the leader's log; the entry's
    ``(term, index)`` becomes the token.  Appending gives every action a strictly
    increasing token even within one leadership epoch, which is what lets the
    store reject a replay from a zombie leader.
    """

    node: RaftNode
    authority: FencingAuthority
    _issued: list[FencingToken] = field(default_factory=list)

    def authorize(
        self,
        *,
        incident_id: str | None = None,
        action_id: str | None = None,
        tool: str | None = None,
        step_index: int | None = None,
    ) -> FencingToken:
        if not self.node.is_leader():
            raise NotLeaderError(
                f"node {self.node.node_id} is not the active leader "
                f"(state={self.node.state.value}, term={self.node.current_term})"
            )
        command = json.dumps(
            {
                "kind": "remediation_action",
                "node_id": self.node.node_id,
                "incident_id": incident_id,
                "action_id": action_id,
                "tool": tool,
                "step_index": step_index,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        term = self.node.current_term
        index = self.node.submit_committed(command)
        if self.node.current_term != term:
            raise NotLeaderError("leadership changed during authorization")
        token = FencingToken(term=term, index=index)
        self.authority.acquire(token, action_id=action_id)
        self._issued.append(token)
        logger.info(
            "REMEDIATION_FENCE_ISSUED node=%s token=%s action=%s tool=%s",
            self.node.node_id,
            token,
            action_id,
            tool,
        )
        return token


class LocalFencingFence:
    """Single-node fence: a fixed term plus a local monotonic counter.

    Used when the controller runs without a Raft cluster.  It keeps the executor
    path identical (every action still carries a fencing token) without
    pretending to offer partition safety.  The counter resumes from the
    persisted watermark, so restarting the process never issues a stale token.
    """

    TERM = 1

    def __init__(self, authority: FencingAuthority | None = None) -> None:
        self.authority = authority or InMemoryFencingAuthority()
        self._lock = threading.Lock()
        self._next: FencingToken | None = None

    def _issue(self) -> FencingToken:
        with self._lock:
            if self._next is None:
                watermark = self.authority.watermark()
                self._next = (
                    FencingToken(term=self.TERM, index=1)
                    if watermark is None
                    else FencingToken(
                        term=max(self.TERM, watermark.term), index=watermark.index + 1
                    )
                )
            token = self._next
            self._next = FencingToken(term=token.term, index=token.index + 1)
            return token

    def authorize(
        self,
        *,
        incident_id: str | None = None,
        action_id: str | None = None,
        tool: str | None = None,
        step_index: int | None = None,
    ) -> FencingToken:
        token = self._issue()
        self.authority.acquire(token, action_id=action_id)
        return token


def leadership_listener(fence: RaftRemediationFence):
    """Build a node listener that publishes new leadership epochs.

    Announcing the election marker token immediately means an older leader's
    tokens are rejected even if it never notices the new term.
    """

    def _listener(node: RaftNode, is_leader: bool, token: FencingToken | None) -> None:
        if not is_leader or token is None:
            return
        try:
            fence.authority.acquire(token, action_id=None)
        except Exception as exc:  # pragma: no cover - stale announcement is harmless
            logger.warning(
                "REMEDIATION_EPOCH_ANNOUNCE_FAILED node=%s token=%s error=%s",
                node.node_id,
                token,
                exc,
            )

    return _listener
