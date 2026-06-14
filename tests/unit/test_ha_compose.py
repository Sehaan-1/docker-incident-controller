from __future__ import annotations

from pathlib import Path

import yaml

from agent.raft.runtime import parse_peer_spec


COMPOSE_HA_PATH = Path(__file__).resolve().parents[2] / "docker-compose.ha.yml"


def test_ha_compose_defines_five_isolated_raft_replicas_with_private_wals():
    compose = yaml.safe_load(COMPOSE_HA_PATH.read_text(encoding="utf-8"))
    services = compose["services"]
    expected_nodes = {f"agent-{index}" for index in range(1, 6)}
    wal_volumes = set()

    assert expected_nodes <= services.keys()
    assert compose["networks"]["raft_internal"]["internal"] is True

    for node_id in expected_nodes:
        service = services[node_id]
        environment = service["environment"]
        assert environment["RAFT_NODE_ID"] == node_id
        assert environment["RAFT_PORT"] == "50051"
        assert environment["RAFT_BIND_ADDRESS"] == "0.0.0.0:50051"
        assert "raft_internal" in service["networks"]

        peers = parse_peer_spec(environment["RAFT_PEERS"])
        assert peers == {peer: f"{peer}:50051" for peer in expected_nodes - {node_id}}

        raft_mounts = [mount for mount in service["volumes"] if mount.endswith(":/raft")]
        assert len(raft_mounts) == 1
        wal_volumes.add(raft_mounts[0].split(":", 1)[0])

    assert len(wal_volumes) == 5
