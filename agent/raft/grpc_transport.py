"""gRPC transport for the Raft RPCs defined in ``proto/raft.proto``.

This is the real network implementation of :class:`agent.raft.transport.Transport`.
It is intentionally thin: the protobuf conversion helpers and a servicer that
forwards calls to :class:`~agent.raft.node.RaftNode` handlers.

The generated stubs (``agent/raft/raft_pb2.py`` / ``raft_pb2_grpc.py``) are
checked in so that ``pip install`` users never need ``protoc``.  Regenerate them
with ``make proto`` after editing the ``.proto`` file.

Importing this module requires the optional ``raft`` extra (``grpcio`` +
``protobuf``); the rest of :mod:`agent.raft` has no such dependency.
"""

from __future__ import annotations

import logging
import socket
import threading
from concurrent import futures
from typing import TYPE_CHECKING

try:  # pragma: no cover - exercised implicitly by every gRPC test
    import grpc
except ImportError as exc:  # pragma: no cover - dependency guard
    raise ImportError(
        "gRPC support requires the optional 'raft' extra: pip install '.[raft]'"
    ) from exc

from agent.raft import raft_pb2, raft_pb2_grpc
from agent.raft.messages import (
    InstallSnapshotRequest,
    AppendEntriesRequest,
    AppendEntriesResponse,
    Envelope,
    LogEntry,
    RaftMessage,
    RaftRequest,
    RaftResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from agent.raft.node import RaftNode

logger = logging.getLogger("agent.raft.grpc")

DEFAULT_RPC_TIMEOUT_S = 1.0
_CHANNEL_OPTIONS = [
    ("grpc.keepalive_time_ms", 5_000),
    ("grpc.keepalive_timeout_ms", 2_000),
    ("grpc.keepalive_permit_without_calls", 1),
]


# ---------------------------------------------------------------------------
# Dataclass <-> protobuf conversion
# ---------------------------------------------------------------------------
def log_entry_to_proto(entry: LogEntry) -> raft_pb2.LogEntry:
    return raft_pb2.LogEntry(term=entry.term, index=entry.index, command=entry.command)


def log_entry_from_proto(proto: raft_pb2.LogEntry) -> LogEntry:
    return LogEntry(term=proto.term, index=proto.index, command=bytes(proto.command))


def request_vote_to_proto(message: RequestVoteRequest) -> raft_pb2.RequestVoteRequest:
    return raft_pb2.RequestVoteRequest(
        term=message.term,
        candidate_id=message.candidate_id,
        last_log_index=message.last_log_index,
        last_log_term=message.last_log_term,
    )


def request_vote_from_proto(proto: raft_pb2.RequestVoteRequest) -> RequestVoteRequest:
    return RequestVoteRequest(
        term=proto.term,
        candidate_id=proto.candidate_id,
        last_log_index=proto.last_log_index,
        last_log_term=proto.last_log_term,
    )


def request_vote_response_to_proto(
    message: RequestVoteResponse,
) -> raft_pb2.RequestVoteResponse:
    return raft_pb2.RequestVoteResponse(
        term=message.term, vote_granted=message.vote_granted, voter_id=message.voter_id
    )


def request_vote_response_from_proto(
    proto: raft_pb2.RequestVoteResponse,
) -> RequestVoteResponse:
    return RequestVoteResponse(
        term=proto.term, vote_granted=proto.vote_granted, voter_id=proto.voter_id
    )


def append_entries_to_proto(
    message: AppendEntriesRequest,
) -> raft_pb2.AppendEntriesRequest:
    return raft_pb2.AppendEntriesRequest(
        term=message.term,
        leader_id=message.leader_id,
        prev_log_index=message.prev_log_index,
        prev_log_term=message.prev_log_term,
        entries=[log_entry_to_proto(entry) for entry in message.entries],
        leader_commit=message.leader_commit,
        leader_last_log_index=message.leader_last_log_index,
        leader_quorum_acks=message.leader_quorum_acks,
        leader_quorum_available=message.leader_quorum_available,
    )


def append_entries_from_proto(
    proto: raft_pb2.AppendEntriesRequest,
) -> AppendEntriesRequest:
    return AppendEntriesRequest(
        term=proto.term,
        leader_id=proto.leader_id,
        prev_log_index=proto.prev_log_index,
        prev_log_term=proto.prev_log_term,
        entries=tuple(log_entry_from_proto(entry) for entry in proto.entries),
        leader_commit=proto.leader_commit,
        leader_last_log_index=proto.leader_last_log_index,
        leader_quorum_acks=proto.leader_quorum_acks,
        leader_quorum_available=proto.leader_quorum_available,
    )


def append_entries_response_to_proto(
    message: AppendEntriesResponse,
) -> raft_pb2.AppendEntriesResponse:
    return raft_pb2.AppendEntriesResponse(
        term=message.term,
        success=message.success,
        match_index=message.match_index,
        follower_id=message.follower_id,
    )


def append_entries_response_from_proto(
    proto: raft_pb2.AppendEntriesResponse,
) -> AppendEntriesResponse:
    return AppendEntriesResponse(
        term=proto.term,
        success=proto.success,
        match_index=proto.match_index,
        follower_id=proto.follower_id,
    )


# ---------------------------------------------------------------------------
# Server
# ---------------------------------------------------------------------------
class GrpcRaftServicer(raft_pb2_grpc.RaftServiceServicer):
    """Adapts the protobuf service definition onto a :class:`RaftNode`."""

    def __init__(self, node: RaftNode) -> None:
        self.node = node

    def RequestVote(  # noqa: N802 - gRPC method naming
        self, request: raft_pb2.RequestVoteRequest, context: grpc.ServicerContext
    ) -> raft_pb2.RequestVoteResponse:
        response = self.node.handle_request_vote(request_vote_from_proto(request))
        return request_vote_response_to_proto(response)

    def InstallSnapshot(self, request, context):
        response = self.node.handle_install_snapshot(
            InstallSnapshotRequest(request.term, request.leader_id, request.snapshot)
        )
        return append_entries_response_to_proto(response)

    def AppendEntries(  # noqa: N802 - gRPC method naming
        self, request: raft_pb2.AppendEntriesRequest, context: grpc.ServicerContext
    ) -> raft_pb2.AppendEntriesResponse:
        response = self.node.handle_append_entries(append_entries_from_proto(request))
        return append_entries_response_to_proto(response)


class GrpcRaftServer:
    """Owns a running gRPC server for one Raft node."""

    def __init__(self, server: grpc.Server, bind_address: str, port: int) -> None:
        self._server = server
        self.bind_address = bind_address
        self.port = port

    def stop(self, grace: float = 0.5) -> None:
        event = self._server.stop(grace)
        event.wait(timeout=grace)

    def __enter__(self) -> GrpcRaftServer:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.stop()


def serve_node(
    node: RaftNode,
    bind_address: str,
    *,
    max_workers: int = 4,
) -> GrpcRaftServer:
    """Start serving ``node``'s Raft RPCs on ``bind_address`` (``host:port``)."""
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=max_workers),
        options=[("grpc.max_receive_message_length", 128 << 20)],
    )
    raft_pb2_grpc.add_RaftServiceServicer_to_server(GrpcRaftServicer(node), server)
    port = server.add_insecure_port(bind_address)
    if port == 0:  # pragma: no cover - configuration error
        raise RuntimeError(f"could not bind gRPC server to {bind_address}")
    server.start()
    logger.info(
        "RAFT_GRPC_SERVER_STARTED node=%s bind_address=%s port=%s",
        node.node_id,
        bind_address,
        port,
    )
    return GrpcRaftServer(server, bind_address, port)


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------
class GrpcTransport:
    """Client-side transport that talks to peers over gRPC."""

    queued = False

    def __init__(
        self,
        addresses: dict[str, str],
        *,
        rpc_timeout_s: float = DEFAULT_RPC_TIMEOUT_S,
        channel_factory=None,
    ) -> None:
        self.addresses = dict(addresses)
        self.rpc_timeout_s = rpc_timeout_s
        self._channel_factory = channel_factory or self._default_channel_factory
        self._channels: dict[str, grpc.Channel] = {}
        self._stubs: dict[str, raft_pb2_grpc.RaftServiceStub] = {}
        self._lock = threading.Lock()
        self._registered: set[str] = set()

    @staticmethod
    def _default_channel_factory(address: str) -> grpc.Channel:
        return grpc.insecure_channel(address, options=_CHANNEL_OPTIONS)

    # -- Transport protocol --------------------------------------------
    def register(self, node: RaftNode) -> None:
        with self._lock:
            self._registered.add(node.node_id)

    def unregister(self, node_id: str) -> None:
        with self._lock:
            self._registered.discard(node_id)
            self._stubs.pop(node_id, None)
            channel = self._channels.pop(node_id, None)
        if channel is not None:
            channel.close()

    def request(self, source_id: str, target_id: str, message: RaftRequest) -> RaftResponse | None:
        address = self.addresses.get(target_id)
        if address is None:
            logger.debug("RAFT_GRPC_UNKNOWN_PEER source=%s target=%s", source_id, target_id)
            return None
        stub = self._stub_for(target_id, address)
        try:
            if isinstance(message, RequestVoteRequest):
                return request_vote_response_from_proto(
                    stub.RequestVote(request_vote_to_proto(message), timeout=self.rpc_timeout_s)
                )
            if isinstance(message, InstallSnapshotRequest):
                request = raft_pb2.InstallSnapshotRequest(
                    term=message.term, leader_id=message.leader_id, snapshot=message.snapshot
                )
                return append_entries_response_from_proto(
                    stub.InstallSnapshot(request, timeout=self.rpc_timeout_s)
                )
            if isinstance(message, AppendEntriesRequest):
                return append_entries_response_from_proto(
                    stub.AppendEntries(append_entries_to_proto(message), timeout=self.rpc_timeout_s)
                )
        except grpc.RpcError as exc:  # pragma: no cover - network failure path
            logger.debug(
                "RAFT_GRPC_CALL_FAILED source=%s target=%s code=%s details=%s",
                source_id,
                target_id,
                getattr(exc, "code", lambda: None)(),
                getattr(exc, "details", lambda: None)(),
            )
            self._invalidate(target_id)
            return None
        raise TypeError(f"not a Raft request: {type(message).__name__}")

    def deliver(self, source_id: str, target_id: str, message: RaftMessage) -> bool:
        """Unused: gRPC returns RPC responses directly from the servicer."""
        logger.debug("RAFT_GRPC_DELIVER_IGNORED source=%s target=%s", source_id, target_id)
        return False

    def drain(self, node_id: str) -> list[Envelope]:
        """No inbox: RPC replies are synchronous in gRPC mode."""
        return []

    def close(self) -> None:
        with self._lock:
            channels = list(self._channels.values())
            self._channels.clear()
            self._stubs.clear()
        for channel in channels:
            channel.close()

    # -- internals ------------------------------------------------------
    def _stub_for(self, node_id: str, address: str) -> raft_pb2_grpc.RaftServiceStub:
        with self._lock:
            stub = self._stubs.get(node_id)
            if stub is not None:
                return stub
            channel = self._channel_factory(address)
            stub = raft_pb2_grpc.RaftServiceStub(channel)
            self._channels[node_id] = channel
            self._stubs[node_id] = stub
            return stub

    def _invalidate(self, node_id: str) -> None:
        with self._lock:
            self._stubs.pop(node_id, None)
            channel = self._channels.pop(node_id, None)
        if channel is not None:
            channel.close()


def free_port(host: str = "127.0.0.1") -> int:
    """Return an unused TCP port (useful for tests and local clusters)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        return int(sock.getsockname()[1])
