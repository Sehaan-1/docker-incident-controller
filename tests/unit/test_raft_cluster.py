"""In-process Raft cluster tests: elections, step-down, quorum commits.

These tests drive the nodes deterministically with ``InProcessCluster.pump``
(queued transport + manual ticks), so only election timers need real time to
pass.  Both a 3-node and a 5-node cluster are exercised.
"""

from __future__ import annotations

import time

import pytest

from agent.raft.cluster import InProcessCluster
from agent.raft.messages import (
    AppendEntriesRequest,
    LogEntry,
    RequestVoteRequest,
)
from agent.raft.node import RaftNode, RaftState
from agent.raft.transport import InProcessTransport


@pytest.fixture
def clusters():
    created: list[InProcessCluster] = []

    def _make(size: int, **kwargs) -> InProcessCluster:
        cluster = InProcessCluster([f"n{index + 1}" for index in range(size)], **kwargs)
        created.append(cluster)
        return cluster

    yield _make
    for cluster in created:
        cluster.shutdown()


# ---------------------------------------------------------------------------
# Single-leader election
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("size", [3, 5])
def test_cluster_elects_exactly_one_leader(clusters, size):
    cluster = clusters(size)
    assert cluster.pump_until(lambda: cluster.leader() is not None, timeout_s=5.0)

    leader = cluster.leader()
    assert leader is not None
    assert leader.state is RaftState.LEADER
    assert leader.current_term >= 1
    assert leader.leader_id == leader.node_id
    assert cluster.quorum_size() == size // 2 + 1
    assert leader.quorum_size == size // 2 + 1

    # Followers learn the leader from the heartbeat.
    assert cluster.pump_until(
        lambda: all(
            node.leader_id == leader.node_id
            for node in cluster.nodes.values()
            if node.node_id != leader.node_id
        ),
        timeout_s=2.0,
    )
    # Still a single leader after a few heartbeat rounds.
    cluster.pump(0.1)
    assert [node.node_id for node in cluster.leaders()] == [leader.node_id]


@pytest.mark.parametrize("size", [3, 5])
def test_leader_appends_fencing_marker_on_election(clusters, size):
    cluster = clusters(size)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None
    marker = leader.log[leader.last_log_index]
    assert marker.term == leader.current_term
    assert marker.is_noop


# ---------------------------------------------------------------------------
# Step-down on a higher term
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("size", [3, 5])
def test_leader_steps_down_on_higher_term_append_entries(clusters, size):
    cluster = clusters(size)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None
    old_term = leader.current_term

    response = leader.handle_append_entries(
        AppendEntriesRequest(
            term=old_term + 5,
            leader_id="intruder",
            prev_log_index=0,
            prev_log_term=0,
            entries=(),
            leader_commit=0,
        )
    )

    assert response.term == old_term + 5
    assert response.success is True
    assert leader.state is RaftState.FOLLOWER
    assert leader.current_term == old_term + 5
    assert leader.leader_id == "intruder"
    assert leader.is_leader() is False


@pytest.mark.parametrize("size", [3, 5])
def test_leader_steps_down_on_higher_term_request_vote(clusters, size):
    cluster = clusters(size)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None
    old_term = leader.current_term

    response = leader.handle_request_vote(
        RequestVoteRequest(
            term=old_term + 9,
            candidate_id="challenger",
            last_log_index=0,
            last_log_term=0,
        )
    )

    assert leader.current_term == old_term + 9
    assert leader.state is RaftState.FOLLOWER
    assert leader.is_leader() is False
    # The challenger's log is behind, so the vote itself is refused.
    assert response.vote_granted is False


# ---------------------------------------------------------------------------
# Election restriction
# ---------------------------------------------------------------------------
def test_vote_is_refused_for_a_candidate_with_a_stale_log():
    node = RaftNode("n1", ["n2", "n3"], InProcessTransport())
    assert node.handle_append_entries(
        AppendEntriesRequest(
            term=1,
            leader_id="n2",
            prev_log_index=0,
            prev_log_term=0,
            entries=(LogEntry(term=1, index=1, command=b"a"), LogEntry(term=1, index=2, command=b"b")),
            leader_commit=2,
        )
    ).success

    stale = node.handle_request_vote(
        RequestVoteRequest(
            term=2, candidate_id="n3", last_log_index=1, last_log_term=1
        )
    )
    assert stale.vote_granted is False

    current = node.handle_request_vote(
        RequestVoteRequest(
            term=3, candidate_id="n3", last_log_index=2, last_log_term=1
        )
    )
    assert current.vote_granted is True


# ---------------------------------------------------------------------------
# Quorum commit tracking
# ---------------------------------------------------------------------------
def test_entry_commits_once_replicated_to_a_quorum(clusters):
    cluster = clusters(3)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None

    index = leader.submit(b'{"action":"restart"}')
    assert index > 1
    cluster.pump(0.1)

    assert leader.commit_index >= index
    for node in cluster.nodes.values():
        assert node.commit_index >= index
        assert node.log[index].command == b'{"action":"restart"}'


def test_entry_does_not_commit_without_a_quorum(clusters):
    cluster = clusters(3)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None
    # Let the election marker commit and the in-flight RPCs drain.
    assert cluster.pump_until(
        lambda: all(node.commit_index >= 1 for node in cluster.nodes.values()),
        timeout_s=2.0,
    )
    cluster.pump(0.02)
    commit_before = leader.commit_index

    # Partition the leader away from both followers; it keeps its role until
    # the lease runs out but can no longer reach a quorum.
    cluster.isolate(leader.node_id)
    index = leader.submit(b"partitioned")
    assert index > commit_before
    cluster.pump(0.15)

    assert leader.commit_index == commit_before
    assert leader.is_leader() is False
    # The two connected followers elect a new leader for a higher term.
    assert cluster.pump_until(
        lambda: any(
            node.state is RaftState.LEADER and node.node_id != leader.node_id
            for node in cluster.nodes.values()
        ),
        timeout_s=2.0,
    )


def test_minority_partition_leader_steps_down_after_lease(clusters):
    cluster = clusters(5)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None
    assert leader.is_leader() is True

    cluster.isolate(leader.node_id)
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline and leader.is_leader():
        cluster.tick_all()
        time.sleep(0.001)

    assert leader.is_leader() is False


# ---------------------------------------------------------------------------
# Re-election after the leader goes away
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("size", [3, 5])
def test_automatic_re_election_after_leader_shutdown(clusters, size):
    cluster = clusters(size)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    first = cluster.leader()
    assert first is not None
    first_term = first.current_term

    crashed = cluster.crash(first.node_id)
    assert crashed.state is RaftState.STOPPED

    second = cluster.wait_for_leader(exclude=[first.node_id], timeout_s=5.0)
    assert second is not None
    assert second.node_id != first.node_id
    assert second.current_term > first_term
    assert cluster.leaders() == [second]

    # The surviving quorum keeps making progress under the new leader.
    index = second.submit(b"after-failover")
    assert cluster.pump_until(
        lambda: all(
            node.commit_index >= index for node in cluster.live_nodes()
        ),
        timeout_s=2.0,
    )
    assert len(cluster.leaders()) == 1


def test_re_election_fails_without_a_quorum(clusters):
    cluster = clusters(3)
    assert cluster.pump_until(lambda: cluster.leader() is not None)
    survivor_id = cluster.leader().node_id

    # Two of three nodes gone: the survivor may campaign but must never win.
    for node_id in [n for n in cluster.nodes if n != survivor_id]:
        cluster.crash(node_id)
    survivor = cluster.nodes[survivor_id]
    starting_term = survivor.current_term

    cluster.pump(0.2)

    assert cluster.leader() is None
    assert survivor.state is not RaftState.LEADER
    assert survivor.current_term > starting_term
    assert survivor.is_leader() is False
