"""Persistence boundary shared by the standalone and replicated pipelines."""

from typing import Any, Protocol

from agent.models.incident import (
    ActionRecord,
    IncidentCandidate,
    IncidentRecord,
    IncidentStatus,
    ObservationRecord,
)
from agent.models.plan import Plan, PlanRecord
from agent.observer.observer import Observation


class OptimisticLockError(RuntimeError):
    """A versioned transition lost its compare-and-swap."""


class Store(Protocol):
    def persist_detection(
        self, observations: list[Observation], candidates: list[IncidentCandidate]
    ) -> tuple[int, list[IncidentRecord]]: ...
    def create_incident(
        self,
        incident_type: str,
        summary: str,
        status: IncidentStatus = IncidentStatus.OPEN,
        last_error_json: dict | None = None,
    ) -> IncidentRecord: ...
    def get_incident(self, incident_id: str) -> IncidentRecord | None: ...
    def list_incidents(self, status: IncidentStatus | None = None) -> list[IncidentRecord]: ...
    def list_incidents_by_statuses(
        self, statuses: list[IncidentStatus]
    ) -> list[IncidentRecord]: ...
    def transition_incident(
        self,
        incident_id: str,
        *,
        from_status: IncidentStatus,
        to_status: IncidentStatus,
        expected_version: int,
        last_error_json: dict | None = None,
        increment_attempt: bool = False,
    ) -> IncidentRecord: ...
    def mark_in_progress_needs_human(self) -> int: ...
    def create_plan(self, plan: Plan) -> PlanRecord: ...
    def latest_plan_for_incident(self, incident_id: str) -> PlanRecord | None: ...
    def record_action_started(
        self,
        *,
        incident_id: str,
        step_index: int,
        tool: str,
        params_json: dict[str, Any],
        plan_id: int | None = None,
        fencing_term: int | None = None,
        fencing_index: int | None = None,
    ) -> ActionRecord: ...
    def finish_action(
        self,
        action_id: int,
        *,
        status: str,
        result_json: dict | None = None,
        error_json: dict | None = None,
    ) -> ActionRecord: ...
    def list_actions(self, incident_id: str | None = None) -> list[ActionRecord]: ...
    def list_observations(self, limit: int = 100) -> list[ObservationRecord]: ...
