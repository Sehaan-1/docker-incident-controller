from __future__ import annotations

import time

from prometheus_client import generate_latest

from agent.raft.node import RaftNode


def test_raft_metrics_track_election_commit_and_snapshot(tmp_path):
    node = RaftNode(
        "metrics-test-node",
        data_dir=tmp_path,
        snapshot_threshold=1,
        on_commit=lambda _entry: None,
        save_state=lambda: b"checkpoint",
        restore_state=lambda _state: None,
    )
    try:
        metrics_before_election = generate_latest().decode()
        assert 'raft_elections_total{node_id="metrics-test-node"} 0.0' in metrics_before_election
        assert (
            'raft_snapshot_duration_seconds_count{node_id="metrics-test-node"} 0.0'
            in metrics_before_election
        )

        # A single-node Raft cluster can elect itself and commits its leadership
        # marker, which also triggers the configured one-entry snapshot.
        node.tick(now=time.monotonic() + 1.0)
        assert node.is_leader()

        metrics = generate_latest().decode()
        assert 'raft_term{node_id="metrics-test-node"} 1.0' in metrics
        assert 'raft_is_leader{node_id="metrics-test-node"} 1.0' in metrics
        assert 'raft_commit_index{node_id="metrics-test-node"} 1.0' in metrics
        assert 'raft_elections_total{node_id="metrics-test-node"} 1.0' in metrics
        assert 'raft_snapshot_duration_seconds_count{node_id="metrics-test-node"} 1.0' in metrics
    finally:
        node.stop()
