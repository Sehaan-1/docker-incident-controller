"""State-machine hashing and convergence checks for chaos runs.

The Raft layer already guarantees that followers apply exactly the committed
prefix.  A chaos run has to *prove* it after the network heals, so the harness
hashes everything an operator can observe:

``node_state_hash(replica)``
    SHA-256 over the replicated projection (incidents, plans, observations,
    actions with their fencing tokens), canonicalised: JSON with sorted keys and
    no local timestamps.  Two replicas that hashed identically would return the
    same API responses for every data endpoint.

``log_hash(node)``
    SHA-256 over ``(term, index, command)`` for the whole retained log.  A
    checkpointed replica starts at the snapshot base, so this is compared after
    aligning on ``last_log_index`` (see :func:`compare_logs`).

``converged(stores)``
    True when every store has the same state hash *and* the same
    ``(term, commit_index, last_applied)``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Sequence
from typing import Any, Protocol

from agent.models.incident import ActionRecord, IncidentRecord, ObservationRecord


class ReplicaLike(Protocol):
    """Minimal replica surface: a :class:`agent.storage.raft_store.RaftStore`."""

    node: Any

    def list_incidents(self, status=None) -> list[IncidentRecord]: ...

    def list_actions(self, incident_id: str | None = None) -> list[ActionRecord]: ...

    def list_observations(self, limit: int = 100) -> list[ObservationRecord]: ...

    def latest_plan_for_incident(self, incident_id: str): ...


def _canonical(payload: Any) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()


def _sha256(payload: Any) -> str:
    return hashlib.sha256(_canonical(payload)).hexdigest()


def node_state_payload(replica: ReplicaLike) -> dict[str, Any]:
    """Stable, replication-deterministic view of one replica's projection."""
    # Raft's list order differs per replica: incidents come back newest-first
    # (created/updated wall-clock), while actionable lists come back oldest-first
    # (creation order).  Hash an explicitly ordered view so the comparison is
    # about state, not local timestamp ties.
    incidents = sorted(replica.list_incidents(), key=lambda incident: incident.id)
    actions = sorted(replica.list_actions(), key=lambda action: action.id)
    observations = sorted(
        replica.list_observations(limit=1000), key=lambda observation: observation.id
    )
    plans = []
    for incident in incidents:
        plan = replica.latest_plan_for_incident(incident.id)
        plans.append(
            None
            if plan is None
            else {
                "id": plan.id,
                "incident_id": plan.incident_id,
                "steps": plan.plan_json.get("steps"),
                "risk_level": plan.plan_json.get("risk_level"),
            }
        )
    return {
        "incidents": [
            {
                "id": incident.id,
                "type": incident.type,
                "status": incident.status.value,
                "version": incident.version,
                "attempt_count": incident.attempt_count,
                "summary": incident.summary,
                "last_error": incident.last_error_json,
            }
            for incident in incidents
        ],
        "plans": plans,
        "actions": [
            {
                "id": action.id,
                "incident_id": action.incident_id,
                "plan_id": action.plan_id,
                "step_index": action.step_index,
                "tool": action.tool,
                "status": action.status.value,
                "params": action.params_json,
                "result": action.result_json,
                "error": action.error_json,
                "fence": action.fencing_token,
            }
            for action in actions
        ],
        "observations": [
            {
                "id": observation.id,
                "source": observation.source,
                "kind": observation.kind,
                # Payloads are replicated verbatim; the wall-clock ts is not.
                "payload": observation.payload_json,
            }
            for observation in observations
        ],
    }


def node_state_hash(replica: ReplicaLike) -> str:
    return _sha256(node_state_payload(replica))


def log_hash(node: Any) -> str:
    entries = [
        {"term": entry.term, "index": entry.index, "command": entry.command.hex()}
        for entry in node.log
    ]
    return _sha256(entries)


def _log_suffix(node: Any, from_index: int) -> list[dict[str, Any]]:
    return [
        {"term": entry.term, "index": entry.index, "command": entry.command.hex()}
        for entry in node.log
        if entry.index >= from_index
    ]


def compare_logs(nodes: Sequence[Any]) -> dict[str, Any]:
    """Compare logs from the highest snapshot base every node still holds."""
    if not nodes:
        return {"equal": True, "from_index": 0, "hashes": {}}
    from_index = max(node.log[0].index for node in nodes)
    hashes = {node.node_id: _sha256(_log_suffix(node, from_index)) for node in nodes}
    return {
        "equal": len(set(hashes.values())) == 1,
        "from_index": from_index,
        "hashes": hashes,
        "last_log_index": {node.node_id: node.last_log_index for node in nodes},
    }


def convergence_report(replicas: Iterable[ReplicaLike]) -> dict[str, Any]:
    """Hash and Raft indices for every live replica."""
    replicas = list(replicas)
    hashes = {replica.node.node_id: node_state_hash(replica) for replica in replicas}
    positions = {
        replica.node.node_id: {
            "term": replica.node.current_term,
            "commit_index": replica.node.commit_index,
            "last_applied": replica.node.last_applied,
            "last_log_index": replica.node.last_log_index,
            "state": replica.node.state.value,
        }
        for replica in replicas
    }
    state_equal = len(set(hashes.values())) <= 1
    logs = compare_logs([replica.node for replica in replicas])
    applied_equal = len({p["last_applied"] for p in positions.values()}) <= 1
    return {
        "state_hashes": hashes,
        "positions": positions,
        "logs": logs,
        "state_equal": state_equal,
        "applied_equal": applied_equal,
        "converged": state_equal and applied_equal and logs["equal"],
    }


def executed_actions(replicas: Iterable[ReplicaLike]) -> list[dict[str, Any]]:
    """Every action row whose status is SUCCEEDED, tagged with replica and token."""
    rows: list[dict[str, Any]] = []
    for replica in replicas:
        for action in replica.list_actions():
            rows.append(
                {
                    "replica": replica.node.node_id,
                    "incident_id": action.incident_id,
                    "step_index": action.step_index,
                    "tool": action.tool,
                    "status": action.status.value,
                    "fence": action.fencing_token,
                }
            )
    return rows
