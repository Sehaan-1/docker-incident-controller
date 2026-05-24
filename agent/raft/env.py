"""Environment helpers shared by the worker, the API and the raft runtime.

Kept dependency-free so that importing it never pulls in gRPC: the API only
needs to know whether this replica participates in a Raft cluster, so that
per-process startup recovery does not fight with the elected leader.
"""

from __future__ import annotations

import os
from collections.abc import Mapping


def raft_enabled(env: Mapping[str, str] | None = None) -> bool:
    """True when this replica is configured to join a Raft cluster."""
    env = os.environ if env is None else env
    return bool(env.get("RAFT_NODE_ID", "").strip() or env.get("RAFT_PEERS", "").strip())
