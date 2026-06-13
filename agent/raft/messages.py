"""Wire-level Raft message types.

These dataclasses are transport agnostic: :mod:`agent.raft.transport` moves them
between nodes in-process, while :mod:`agent.raft.grpc_transport` converts them to
and from the protobuf messages declared in ``proto/raft.proto``.

Keeping the algorithm free of generated code means the Raft core can be tested
(and reasoned about) without a protobuf/grpc runtime installed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Union


@dataclass(frozen=True)
class LogEntry:
    """One replicated log entry.

    Index ``0`` is reserved for the sentinel entry every log starts with
    (``term=0``), which keeps prev-log lookups branch-free.
    """

    term: int
    index: int
    command: bytes = b""

    @property
    def is_noop(self) -> bool:
        """True for the leadership marker appended when a node is elected."""
        return not self.command


@dataclass(frozen=True)
class RequestVoteRequest:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class RequestVoteResponse:
    term: int
    vote_granted: bool
    voter_id: str = ""


@dataclass(frozen=True)
class AppendEntriesRequest:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: tuple[LogEntry, ...] = field(default_factory=tuple)
    leader_commit: int = 0
    # Observability metadata piggy-backed on heartbeats. It does not participate
    # in Raft's safety decisions; followers use it for their read-only status API.
    leader_last_log_index: int = 0
    leader_quorum_acks: int = 0
    leader_quorum_available: bool = False


@dataclass(frozen=True)
class AppendEntriesResponse:
    term: int
    success: bool
    match_index: int = 0
    follower_id: str = ""


@dataclass(frozen=True)
class InstallSnapshotRequest:
    term: int
    leader_id: str
    snapshot: bytes


RaftRequest = Union[RequestVoteRequest, AppendEntriesRequest, InstallSnapshotRequest]
RaftResponse = Union[RequestVoteResponse, AppendEntriesResponse]
RaftMessage = Union[RaftRequest, RaftResponse]

REQUEST_TYPES: tuple[type, ...] = (RequestVoteRequest, AppendEntriesRequest, InstallSnapshotRequest)
RESPONSE_TYPES: tuple[type, ...] = (RequestVoteResponse, AppendEntriesResponse)


@dataclass(frozen=True)
class Envelope:
    """A message queued for delivery, tagged with its origin node id."""

    src: str
    message: RaftMessage


def is_request(message: object) -> bool:
    return isinstance(message, REQUEST_TYPES)


def is_response(message: object) -> bool:
    return isinstance(message, RESPONSE_TYPES)
