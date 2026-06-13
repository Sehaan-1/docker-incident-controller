from __future__ import annotations

from types import SimpleNamespace

from fastapi.testclient import TestClient

from agent.api.main import app
from agent.models.incident import IncidentStatus
from agent.raft.cluster import InProcessCluster


def test_healthz_and_incident_listing(monkeypatch, tmp_path):
    monkeypatch.setenv("INCIDENT_DB_PATH", str(tmp_path / "incidents.sqlite3"))

    with TestClient(app) as client:
        incident = client.app.state.store.create_incident(
            incident_type="TEST_INCIDENT",
            summary="Synthetic plumbing incident",
            status=IncidentStatus.OPEN,
        )

        health = client.get("/healthz")
        incidents = client.get("/incidents", params={"status": "OPEN"})
        incident_detail = client.get(f"/incidents/{incident.id}")
        observations = client.get("/observations")
        missing = client.get("/incidents/does-not-exist")
        cluster_status = client.get("/cluster/status")

    assert health.status_code == 200
    assert health.json() == {"status": "ok"}
    assert incidents.status_code == 200
    assert incidents.json()[0]["id"] == incident.id
    assert incident_detail.status_code == 200
    assert incident_detail.json()["type"] == "TEST_INCIDENT"
    assert observations.status_code == 200
    assert observations.json() == []
    assert missing.status_code == 404
    assert cluster_status.status_code == 200
    assert cluster_status.json()["enabled"] is False


def test_cluster_status_is_readable_on_a_follower(monkeypatch):
    cluster = InProcessCluster(
        ["agent-1", "agent-2", "agent-3"],
        election_timeout_range=(0.02, 0.04),
        heartbeat_interval_s=0.005,
    )
    try:
        assert cluster.pump_until(
            lambda: cluster.leader() is not None
            and all(node.leader_id == cluster.leader().node_id for node in cluster.nodes.values())
        )
        leader = cluster.leader()
        assert leader is not None
        follower = next(node for node in cluster.nodes.values() if node is not leader)
        monkeypatch.setenv("RAFT_NODE_ID", follower.node_id)

        with TestClient(app) as client:
            client.app.state.raft_store = SimpleNamespace(node=follower)
            response = client.get("/cluster/status")
            incident_read = client.get("/incidents")

        assert response.status_code == 200
        assert incident_read.status_code == 503
        status = response.json()
        assert status["node_id"] == follower.node_id
        assert status["state"] == "FOLLOWER"
        assert status["leader_id"] == leader.node_id
        assert status["quorum_size"] == 2
        assert status["quorum_available"] is True
        assert status["healthy"] is True
        assert isinstance(status["replication_lag"], int)
    finally:
        cluster.shutdown()
