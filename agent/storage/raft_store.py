"""Deterministic incident commands. Only committed entries reach SQLite;
the private in-memory database is a disposable projection, never a second WAL.
"""

import json
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime

from pydantic import TypeAdapter
from pydantic_core import to_json

from agent.models.incident import IncidentCandidate, IncidentStatus
from agent.models.plan import Plan
from agent.observer.observer import Observation
from agent.raft.messages import LogEntry
from agent.raft.node import RaftNode
from agent.storage.sqlite_store import SQLiteStore
from agent.storage.store import OptimisticLockError

_observations = TypeAdapter(list[Observation])
_candidates = TypeAdapter(list[IncidentCandidate])


class _Projection(SQLiteStore):
    """Reuse standalone schema, CAS and IncidentStateMachine transition checks."""

    def __init__(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self._create_schema(self.db)

    @contextmanager
    def connection(self):
        with self.db:
            yield self.db

    def _timestamp(self):
        return self.timestamp

    def _incident_id(self):
        self.ordinal += 1
        return str(uuid.uuid5(self.command_id, str(self.ordinal)))

    def execute(self, cmd):
        self.timestamp = cmd["timestamp"]
        self.command_id = uuid.UUID(cmd["id"])
        self.ordinal = 0
        args = cmd["args"]
        match cmd["kind"]:
            case "detect":
                return self.persist_detection(
                    _observations.validate_python(args["observations"]),
                    _candidates.validate_python(args["candidates"]),
                )
            case "create":
                args["status"] = IncidentStatus(args["status"])
                return self.create_incident(**args)
            case "transition":
                for key in ("from_status", "to_status"):
                    args[key] = IncidentStatus(args[key])
                return self.transition_incident(**args)
            case "plan":
                return self.create_plan(Plan.model_validate(args["plan"]))
            case "start_action":
                return self.record_action_started(**args)
            case "finish_action":
                return self.finish_action(**args)
            case "recover":
                return self.mark_in_progress_needs_human()
            case _:
                raise RuntimeError("unknown incident command")


def recovery_command() -> bytes:
    """Leadership marker: recover abandoned work before any new pipeline entries."""
    return to_json(
        dict(kind="recover", id=str(uuid.uuid4()), timestamp=datetime.now(UTC).isoformat(), args={})
    )


class RaftStore:
    def __init__(self, node_id: str, *args, **kwargs):
        self._projection = _Projection()
        self._lock = threading.RLock()
        self._pending = {}
        self.node = RaftNode(
            node_id,
            *args,
            on_commit=self._apply,
            save_state=self._save,
            restore_state=self._restore,
            **kwargs,
        )

    def _save(self):
        with self._lock:
            return self._projection.db.serialize()

    def _restore(self, state):
        with self._lock:
            self._projection.db.deserialize(state)
            self._projection.db.execute("SELECT id FROM incidents LIMIT 1")

    def _apply(self, entry: LogEntry):
        if entry.is_noop:
            return
        cmd = json.loads(entry.command)
        if cmd["kind"] == "remediation_action":
            # Authorization intent only. Never invoke tools during replay.
            return
        with self._lock:
            try:
                result = self._projection.execute(cmd)
            except (OptimisticLockError, sqlite3.IntegrityError, ValueError) as exc:
                # Rejected operations are deterministic no-ops, not storage faults.
                result = exc
            if cmd["id"] in self._pending:
                self._pending[cmd["id"]] = result

    def _write(self, kind, **args):
        key = str(uuid.uuid4())
        payload = to_json(
            dict(id=key, kind=kind, timestamp=datetime.now(UTC).isoformat(), args=args)
        )
        with self._lock:
            self._pending[key] = None
        try:
            self.node.submit_committed(payload)
        finally:
            with self._lock:
                result = self._pending.pop(key)
        if isinstance(result, Exception):
            raise result
        if result is None:
            raise RuntimeError("command not applied")
        return result

    def persist_detection(self, observations, candidates):
        return self._write("detect", observations=observations, candidates=candidates)

    def create_incident(
        self, incident_type, summary, status=IncidentStatus.OPEN, last_error_json=None
    ):
        return self._write(
            "create",
            incident_type=incident_type,
            summary=summary,
            status=status,
            last_error_json=last_error_json,
        )

    def transition_incident(self, incident_id, **kwargs):
        return self._write("transition", incident_id=incident_id, **kwargs)

    def create_plan(self, plan):
        return self._write("plan", plan=plan)

    def record_action_started(self, **kwargs):
        return self._write("start_action", **kwargs)

    def finish_action(self, action_id, **kwargs):
        return self._write("finish_action", action_id=action_id, **kwargs)

    def mark_in_progress_needs_human(self):
        return self._write("recover")

    def get_incident(self, incident_id):
        with self._lock:
            return self._projection.get_incident(incident_id)

    def list_incidents(self, status=None):
        with self._lock:
            return self._projection.list_incidents(status)

    def list_incidents_by_statuses(self, statuses):
        with self._lock:
            return self._projection.list_incidents_by_statuses(statuses)

    def latest_plan_for_incident(self, incident_id):
        with self._lock:
            return self._projection.latest_plan_for_incident(incident_id)

    def list_actions(self, incident_id=None):
        with self._lock:
            return self._projection.list_actions(incident_id)

    def list_observations(self, limit=100):
        with self._lock:
            return self._projection.list_observations(limit)
