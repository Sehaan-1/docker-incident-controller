"""End-to-end gRPC Raft test: real sockets, real protobuf, real server threads."""

from __future__ import annotations

import time

import pytest

pytest.importorskip("grpc")

from agent.raft.grpc_transport import (  # noqa: E402 - after importorskip
    GrpcRaftServer,
    GrpcTransport,
    free_port,
    serve_node,
)
from agent.raft.node import RaftNode, RaftState  # noqa: E402
from agent.raft.transport import Transport  # noqa: E402


class GrpcCluster:
    """Minimal 3-node gRPC cluster used by the end-to-end test."""

    def __init__(self, size: int = 3) -> None:
        self.ports = {f"n{i + 1}": free_port() for i in range(size)}
        addresses = {node_id: f"127.0.0.1:{port}" for node_id, port in self.ports.items()}
        self.transport = GrpcTransport(addresses, rpc_timeout_s=0.5)
        self.nodes: dict[str, RaftNode] = {}
        self.servers: dict[str, GrpcRaftServer] = {}

        for node_id, port in self.ports.items():
            node = RaftNode(
                node_id,
                [peer for peer in addresses if peer != node_id],
                self.transport,
                election_timeout_range=(0.05, 0.12),
                heartbeat_interval_s=0.01,
                tick_interval_s=0.005,
                leader_lease_s=0.05,
            )
            self.nodes[node_id] = node
            self.servers[node_id] = serve_node(node, f"127.0.0.1:{port}")

    def start(self) -> None:
        for node in self.nodes.values():
            node.start()

    def leaders(self) -> list[RaftNode]:
        return [node for node in self.nodes.values() if node.state is RaftState.LEADER]

    def wait_for_leader(self, timeout_s: float = 5.0) -> RaftNode | None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            leaders = self.leaders()
            if len(leaders) == 1:
                return leaders[0]
            time.sleep(0.01)
        return None

    def close(self) -> None:
        for node in self.nodes.values():
            node.stop()
        for server in self.servers.values():
            server.stop(grace=0.1)
        self.transport.close()


@pytest.fixture
def grpc_cluster():
    cluster = GrpcCluster()
    cluster.start()
    try:
        yield cluster
    finally:
        cluster.close()


def test_grpc_transport_satisfies_the_transport_protocol(grpc_cluster):
    assert isinstance(grpc_cluster.transport, Transport)
    assert grpc_cluster.transport.drain("n1") == []


def test_three_node_grpc_cluster_elects_one_leader(grpc_cluster):
    leader = grpc_cluster.wait_for_leader(timeout_s=5.0)
    assert leader is not None
    assert leader.current_term >= 1
    assert leader.is_leader() is True
    assert len(grpc_cluster.leaders()) == 1


def test_entries_replicate_over_grpc(grpc_cluster):
    leader = grpc_cluster.wait_for_leader(timeout_s=5.0)
    assert leader is not None

    index = leader.submit(b'{"kind":"remediation_action"}')
    assert leader.wait_for_commit(index, timeout_s=5.0)

    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if all(node.commit_index >= index for node in grpc_cluster.nodes.values()):
            break
        time.sleep(0.01)
    for node in grpc_cluster.nodes.values():
        assert node.log[index].command == b'{"kind":"remediation_action"}'


def test_grpc_node_rejects_stale_terms(grpc_cluster):
    leader = grpc_cluster.wait_for_leader(timeout_s=5.0)
    assert leader is not None

    # A follower talking to the leader through real gRPC with a lower term.
    follower_id = next(node_id for node_id in grpc_cluster.nodes if node_id != leader.node_id)
    follower = grpc_cluster.nodes[follower_id]
    assert follower.current_term <= leader.current_term

    from agent.raft.messages import AppendEntriesRequest

    response = grpc_cluster.transport.request(
        follower_id,
        leader.node_id,
        AppendEntriesRequest(
            term=0,
            leader_id=follower_id,
            prev_log_index=0,
            prev_log_term=0,
            entries=(),
            leader_commit=0,
        ),
    )
    assert response is not None
    assert response.term == leader.current_term
    assert response.success is False


def test_grpc_peer_shutdown_triggers_re_election(grpc_cluster):
    leader = grpc_cluster.wait_for_leader(timeout_s=5.0)
    assert leader is not None
    first_id = leader.node_id
    first_term = leader.current_term

    leader.stop()
    grpc_cluster.servers.pop(first_id).stop(grace=0.1)

    deadline = time.monotonic() + 8.0
    successor = None
    while time.monotonic() < deadline:
        candidates = [
            node
            for node in grpc_cluster.nodes.values()
            if node.state is RaftState.LEADER and node.node_id != first_id
        ]
        if len(candidates) == 1:
            successor = candidates[0]
            break
        time.sleep(0.02)

    assert successor is not None
    assert successor.current_term > first_term
