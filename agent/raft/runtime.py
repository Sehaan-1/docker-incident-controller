"""Process wiring for a Raft-enabled agent replica.

Each replica runs three things:

1. a :class:`~agent.raft.node.RaftNode` (consensus),
2. a gRPC server exposing the ``proto/raft.proto`` service, and
3. the remediation loop — but only while the node holds leadership.

Configuration comes from the environment so the existing CLI keeps working::

    RAFT_NODE_ID=agent-1
    RAFT_PEERS=agent-2=agent-2:19001,agent-3=agent-3:19001
    RAFT_BIND_ADDRESS=0.0.0.0:19001
    RAFT_ELECTION_TIMEOUT_MIN_MS=150
    RAFT_ELECTION_TIMEOUT_MAX_MS=300
    RAFT_HEARTBEAT_INTERVAL_MS=50

All replicas must share ``INCIDENT_DB_PATH`` (or an equivalent external store):
this is used only for the external remediation fencing watermark. Each replica
owns its own WAL, checkpoint and incident projection.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from threading import Event
from typing import TYPE_CHECKING

from agent.raft.env import raft_enabled
from agent.raft.fencing import SQLiteFencingAuthority
from agent.raft.grpc_transport import GrpcRaftServer, GrpcTransport, serve_node
from agent.raft.leadership import (
    RaftLeadershipGate,
    RaftRemediationFence,
    leadership_listener,
)
from agent.raft.node import (
    DEFAULT_ELECTION_TIMEOUT_RANGE_S,
    DEFAULT_HEARTBEAT_INTERVAL_S,
)
from agent.storage.raft_store import RaftStore, recovery_command
from agent.storage.sqlite_store import SQLiteStore

if TYPE_CHECKING:  # pragma: no cover - typing only
    from agent.pipeline.orchestrator import RemediationOrchestrator

logger = logging.getLogger("agent.raft.runtime")

DEFAULT_RAFT_PORT = 19001
DEFAULT_BIND_HOST = "0.0.0.0"


@dataclass(frozen=True)
class RaftSettings:
    """Cluster identity for one replica."""

    node_id: str
    peers: dict[str, str] = field(default_factory=dict)
    bind_address: str = f"{DEFAULT_BIND_HOST}:{DEFAULT_RAFT_PORT}"
    election_timeout_range_s: tuple[float, float] = DEFAULT_ELECTION_TIMEOUT_RANGE_S
    heartbeat_interval_s: float = DEFAULT_HEARTBEAT_INTERVAL_S
    rpc_timeout_s: float = 1.0
    data_dir: str | None = None
    snapshot_threshold: int = 1000

    @property
    def peer_ids(self) -> tuple[str, ...]:
        return tuple(self.peers)

    @property
    def quorum_size(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    @property
    def leader_lease_s(self) -> float:
        return self.election_timeout_range_s[0]

    def validate(self) -> None:
        if self.snapshot_threshold <= 0:
            raise ValueError("snapshot threshold must be positive")
        if "/" in self.node_id or self.node_id in (".", ".."):
            raise ValueError("invalid node id")
        if not self.node_id:
            raise ValueError("RAFT_NODE_ID must be set")
        if self.node_id in self.peers:
            raise ValueError(
                f"RAFT_PEERS must not contain this node ({self.node_id}); "
                "list only the peers of this replica"
            )
        low, high = self.election_timeout_range_s
        if not 0 < low <= high:
            raise ValueError("invalid election timeout range")
        if self.heartbeat_interval_s <= 0:
            raise ValueError("invalid heartbeat interval")
        if self.heartbeat_interval_s >= low:
            raise ValueError(
                "RAFT_HEARTBEAT_INTERVAL must be shorter than the minimum election timeout"
            )


def parse_peer_spec(spec: str) -> dict[str, str]:
    """Parse peer endpoints into a mapping.

    The explicit ``node-id=host:port`` form supports arbitrary node IDs. The
    shorthand ``host:port`` form uses the hostname as the node ID, which is
    convenient for Compose service names such as ``agent-2:50051``.
    """
    peers: dict[str, str] = {}
    for chunk in spec.split(","):
        entry = chunk.strip()
        if not entry:
            continue
        node_id, separator, address = entry.partition("=")
        if separator:
            node_id, address = node_id.strip(), address.strip()
        else:
            address = entry
            host, port_separator, port = address.rpartition(":")
            if not port_separator or not host.strip() or not port.strip():
                raise ValueError(f"invalid RAFT_PEERS entry: {entry!r}")
            node_id = host.strip().strip("[]")
        if not node_id or not address:
            raise ValueError(f"invalid RAFT_PEERS entry: {entry!r}")
        if node_id in peers:
            raise ValueError(f"duplicate RAFT_PEERS entry: {node_id!r}")
        peers[node_id] = address
    return peers


def settings_from_env(env: Mapping[str, str] | None = None) -> RaftSettings | None:
    """Build settings from the environment, or None when Raft is disabled."""
    env = os.environ if env is None else env
    node_id = env.get("RAFT_NODE_ID", "").strip()
    peers_spec = env.get("RAFT_PEERS", "").strip()
    if not raft_enabled(env):
        return None
    if not node_id:
        raise ValueError("RAFT_PEERS is set but RAFT_NODE_ID is missing")

    low_ms = float(env.get("RAFT_ELECTION_TIMEOUT_MIN_MS", "150"))
    high_ms = float(env.get("RAFT_ELECTION_TIMEOUT_MAX_MS", "300"))
    heartbeat_ms = float(env.get("RAFT_HEARTBEAT_INTERVAL_MS", "50"))
    port = env.get("RAFT_PORT", str(DEFAULT_RAFT_PORT))
    bind_address = env.get("RAFT_BIND_ADDRESS", f"{DEFAULT_BIND_HOST}:{port}")

    settings = RaftSettings(
        node_id=node_id,
        data_dir=env.get("RAFT_DATA_DIR"),
        snapshot_threshold=int(env.get("RAFT_SNAPSHOT_THRESHOLD", "1000")),
        peers=parse_peer_spec(peers_spec),
        bind_address=bind_address,
        election_timeout_range_s=(low_ms / 1000.0, high_ms / 1000.0),
        heartbeat_interval_s=heartbeat_ms / 1000.0,
        rpc_timeout_s=float(env.get("RAFT_RPC_TIMEOUT_S", "1.0")),
    )
    settings.validate()
    return settings


class RaftRuntime:
    """A node, its gRPC server, and the leadership/fencing wiring."""

    def __init__(
        self,
        store: RaftStore,
        server: GrpcRaftServer | None,
        transport: GrpcTransport,
        authority: SQLiteFencingAuthority,
        fence: RaftRemediationFence,
        gate: RaftLeadershipGate,
    ) -> None:
        self.store = store
        self.node = store.node
        self.server = server
        self.transport = transport
        self.authority = authority
        self.fence = fence
        self.gate = gate

    @classmethod
    def build(cls, settings: RaftSettings, store: SQLiteStore) -> RaftRuntime:
        settings.validate()
        transport = GrpcTransport(
            addresses=dict(settings.peers), rpc_timeout_s=settings.rpc_timeout_s
        )
        store.initialize()
        replicated = RaftStore(
            settings.node_id,
            settings.peer_ids,
            transport,
            data_dir=settings.data_dir or store.db_path.parent / "raft" / settings.node_id,
            snapshot_threshold=settings.snapshot_threshold,
            leadership_command=recovery_command,
            election_timeout_range=settings.election_timeout_range_s,
            heartbeat_interval_s=settings.heartbeat_interval_s,
            leader_lease_s=settings.leader_lease_s,
        )
        node = replicated.node
        authority = SQLiteFencingAuthority(store)
        fence = RaftRemediationFence(node=node, authority=authority)
        node.add_leadership_listener(leadership_listener(fence))
        server = serve_node(node, settings.bind_address)
        logger.info(
            "RAFT_RUNTIME_READY node=%s bind=%s peers=%s quorum=%s",
            settings.node_id,
            settings.bind_address,
            ",".join(settings.peer_ids) or "-",
            settings.quorum_size,
        )
        return cls(
            store=replicated,
            server=server,
            transport=transport,
            authority=authority,
            fence=fence,
            gate=RaftLeadershipGate(node=node),
        )

    def run(
        self,
        orchestrator: RemediationOrchestrator,
        stop_event: Event,
        poll_interval_s: float,
    ) -> None:
        """Run the gated remediation loop until ``stop_event`` is set."""
        self.node.start()
        try:
            orchestrator.run_polling_loop(stop_event, poll_interval_s)
        finally:
            self.close()

    def close(self) -> None:
        self.node.stop()
        if self.server is not None:
            self.server.stop()
        self.transport.close()


def build_runtime_from_env(store: SQLiteStore) -> RaftRuntime | None:
    settings = settings_from_env()
    if settings is None:
        return None
    return RaftRuntime.build(settings, store)
