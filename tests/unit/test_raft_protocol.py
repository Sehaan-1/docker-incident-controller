"""Wire-format tests for ``proto/raft.proto`` and the Raft message layer."""

from __future__ import annotations

from pathlib import Path

import pytest

from agent.raft import raft_pb2
from agent.raft.messages import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LogEntry,
    RequestVoteRequest,
    RequestVoteResponse,
    is_request,
    is_response,
)

PROTO_PATH = Path(__file__).resolve().parents[2] / "proto" / "raft.proto"


# ---------------------------------------------------------------------------
# Schema contract
# ---------------------------------------------------------------------------
def test_proto_source_exists_and_declares_service():
    assert PROTO_PATH.is_file(), "proto/raft.proto is part of the public contract"
    source = PROTO_PATH.read_text()
    assert "service RaftService" in source
    assert "rpc RequestVote(RequestVoteRequest) returns (RequestVoteResponse)" in source
    assert "rpc AppendEntries(AppendEntriesRequest) returns (AppendEntriesResponse)" in source


def test_request_vote_fields_match_specification():
    descriptor = raft_pb2.RequestVoteRequest.DESCRIPTOR
    assert [field.name for field in descriptor.fields] == [
        "term",
        "candidate_id",
        "last_log_index",
        "last_log_term",
    ]
    response = raft_pb2.RequestVoteResponse.DESCRIPTOR
    assert {field.name for field in response.fields} == {
        "term",
        "vote_granted",
        "voter_id",
    }


def test_append_entries_fields_match_specification():
    descriptor = raft_pb2.AppendEntriesRequest.DESCRIPTOR
    assert [field.name for field in descriptor.fields] == [
        "term",
        "leader_id",
        "prev_log_index",
        "prev_log_term",
        "entries",
        "leader_commit",
        "leader_last_log_index",
        "leader_quorum_acks",
        "leader_quorum_available",
    ]
    assert descriptor.fields_by_name["entries"].message_type.name == "LogEntry"
    log_entry = raft_pb2.LogEntry.DESCRIPTOR
    assert {field.name for field in log_entry.fields} == {"term", "index", "command"}


def test_service_exposes_all_raft_rpcs():
    service = raft_pb2.DESCRIPTOR.services_by_name["RaftService"]
    assert {method.name for method in service.methods} == {"RequestVote", "AppendEntries", "InstallSnapshot"}


# ---------------------------------------------------------------------------
# Dataclass semantics
# ---------------------------------------------------------------------------
def test_log_entry_flags_leadership_noop():
    assert LogEntry(term=1, index=1).is_noop is True
    assert LogEntry(term=1, index=2, command=b"restart").is_noop is False


def test_messages_are_immutable_and_identify_their_direction():
    request = AppendEntriesRequest(
        term=3,
        leader_id="n1",
        prev_log_index=4,
        prev_log_term=2,
        entries=(LogEntry(term=3, index=5, command=b"x"),),
        leader_commit=4,
    )
    with pytest.raises(Exception):
        request.term = 4  # type: ignore[misc]

    assert is_request(request) is True
    assert is_response(request) is False
    assert is_request(RequestVoteResponse(term=1, vote_granted=True)) is False
    assert is_response(AppendEntriesResponse(term=1, success=True)) is True


# ---------------------------------------------------------------------------
# Protobuf round-trips
# ---------------------------------------------------------------------------
def test_request_vote_protobuf_roundtrip():
    grpc_transport = pytest.importorskip("agent.raft.grpc_transport")
    original = RequestVoteRequest(
        term=7, candidate_id="node-2", last_log_index=11, last_log_term=6
    )
    encoded = grpc_transport.request_vote_to_proto(original)
    decoded = grpc_transport.request_vote_from_proto(
        raft_pb2.RequestVoteRequest.FromString(encoded.SerializeToString())
    )
    assert decoded == original


def test_append_entries_protobuf_roundtrip_including_entries_and_commit():
    grpc_transport = pytest.importorskip("agent.raft.grpc_transport")
    original = AppendEntriesRequest(
        term=9,
        leader_id="node-1",
        prev_log_index=3,
        prev_log_term=8,
        entries=(
            LogEntry(term=9, index=4, command=b'{"tool":"restart_container"}'),
            LogEntry(term=9, index=5),
        ),
        leader_commit=3,
        leader_last_log_index=5,
        leader_quorum_acks=2,
        leader_quorum_available=True,
    )
    encoded = grpc_transport.append_entries_to_proto(original)
    decoded = grpc_transport.append_entries_from_proto(
        raft_pb2.AppendEntriesRequest.FromString(encoded.SerializeToString())
    )
    assert decoded == original
    assert decoded.entries[1].is_noop


def test_responses_protobuf_roundtrip():
    grpc_transport = pytest.importorskip("agent.raft.grpc_transport")
    vote = RequestVoteResponse(term=4, vote_granted=True, voter_id="node-3")
    append = AppendEntriesResponse(
        term=4, success=False, match_index=12, follower_id="node-3"
    )

    assert (
        grpc_transport.request_vote_response_from_proto(
            raft_pb2.RequestVoteResponse.FromString(
                grpc_transport.request_vote_response_to_proto(vote).SerializeToString()
            )
        )
        == vote
    )
    assert (
        grpc_transport.append_entries_response_from_proto(
            raft_pb2.AppendEntriesResponse.FromString(
                grpc_transport.append_entries_response_to_proto(append).SerializeToString()
            )
        )
        == append
    )
