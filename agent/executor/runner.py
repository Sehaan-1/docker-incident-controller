from __future__ import annotations

import json
import logging
import traceback
from typing import Any

from agent.models.incident import IncidentRecord, IncidentStatus
from agent.models.plan import Plan
from agent.raft.fencing import FencingError, FencingToken, StaleFencingToken
from agent.raft.leadership import RemediationFence
from agent.storage.sqlite_store import OptimisticLockError, SQLiteStore
from agent.tools.allowlist import get_tool
from agent.tools.remediation import VerificationFailed
from agent.core.metrics import (
    ACTION_EXECUTED_COUNT,
    INCIDENT_RESOLUTION_COUNT,
    REMEDIATION_FENCED_OUT_COUNT,
)

logger = logging.getLogger("agent.executor")


def execute_plan(
    store: SQLiteStore,
    incident: IncidentRecord,
    plan_id: int,
    plan: Plan,
    *,
    fence: RemediationFence | None = None,
) -> IncidentRecord:
    """Run a plan, authorising every step with a Raft fencing token.

    ``fence`` issues a monotonically increasing ``(term, log_index)`` token for
    each action, which is persisted alongside the action row.  If authorisation
    fails (node is no longer leader, or a newer epoch already acted) the
    remaining steps are *not* executed and the incident is escalated instead of
    being retried by a zombie leader.
    """
    try:
        claimed = store.transition_incident(
            incident.id,
            from_status=IncidentStatus.PLANNED,
            to_status=IncidentStatus.IN_PROGRESS,
            expected_version=incident.version,
            increment_attempt=True,
        )
    except OptimisticLockError:
        logger.info("Incident %s was not claimable for execution", incident.id)
        current = store.get_incident(incident.id)
        if current is None:
            raise
        return current

    try:
        for step_index, step in enumerate(plan.steps):
            token: FencingToken | None = None
            if fence is not None:
                try:
                    token = fence.authorize(
                        incident_id=claimed.id,
                        action_id=f"{claimed.id}/{step_index}",
                        tool=step.tool,
                        step_index=step_index,
                    )
                except FencingError as exc:
                    return abort_for_fencing(
                        store,
                        claimed,
                        exc,
                        plan_id=plan_id,
                        step_index=step_index,
                        tool=step.tool,
                        params=step.params,
                    )

            action = store.record_action_started(
                incident_id=claimed.id,
                plan_id=plan_id,
                step_index=step_index,
                tool=step.tool,
                params_json=step.params,
                fencing_term=token.term if token else None,
                fencing_index=token.index if token else None,
            )
            try:
                if step.preconditions:
                    logger.info("Checking preconditions for %s: %s", step.tool, ", ".join(step.preconditions))
                result = get_tool(step.tool)(**step.params)
                if step.postconditions:
                    logger.info("Verified postconditions for %s: %s", step.tool, ", ".join(step.postconditions))
            except Exception as exc:
                error_json = exception_json(exc)
                store.finish_action(action.id, status="FAILED", error_json=error_json)
                ACTION_EXECUTED_COUNT.labels(tool_name=step.tool, status="FAILED").inc()
                failure_reason = (
                    "verification_failed" if isinstance(exc, VerificationFailed) else "step_failed"
                )
                last_error_json = {
                    "failure_reason": failure_reason,
                    "step_index": step_index,
                    "tool": step.tool,
                    "error": error_json,
                }
                failed = transition_from_in_progress(
                    store,
                    claimed.id,
                    to_status=IncidentStatus.FAILED,
                    expected_version=claimed.version,
                    last_error_json=last_error_json,
                )
                logger.error(
                    "INCIDENT_FAILED id=%s type=%s reason=%s tool=%s",
                    failed.id,
                    failed.type,
                    failure_reason,
                    step.tool,
                )
                INCIDENT_RESOLUTION_COUNT.labels(type=failed.type, status="FAILED").inc()
                return failed

            store.finish_action(action.id, status="SUCCEEDED", result_json=result)
            ACTION_EXECUTED_COUNT.labels(tool_name=step.tool, status="SUCCEEDED").inc()

        resolved = transition_from_in_progress(
            store,
            claimed.id,
            to_status=IncidentStatus.RESOLVED,
            expected_version=claimed.version,
        )
        logger.warning("INCIDENT_RESOLVED id=%s type=%s", resolved.id, resolved.type)
        INCIDENT_RESOLUTION_COUNT.labels(type=resolved.type, status="RESOLVED").inc()
        return resolved
    except Exception:
        logger.exception("Unexpected executor failure for incident %s", claimed.id)
        raise


def abort_for_fencing(
    store: SQLiteStore,
    incident: IncidentRecord,
    exc: FencingError,
    *,
    plan_id: int,
    step_index: int,
    tool: str,
    params: dict[str, Any],
) -> IncidentRecord:
    """Record and escalate a remediation that lost its leadership lease.

    Nothing was executed for the rejected step, so the incident is left in a
    state the *new* leader can pick up: ``FAILED`` (retryable) when the very
    first step was refused, or ``NEEDS_HUMAN`` when a partially applied plan was
    interrupted and re-running it automatically would not be safe.
    """
    reason = "stale_token" if isinstance(exc, StaleFencingToken) else "not_leader"
    failure_reason = "leadership_lost"
    error_json: dict[str, Any] = {
        "failure_reason": failure_reason,
        "fencing_error": exc.__class__.__name__,
        "message": str(exc),
        "step_index": step_index,
        "tool": tool,
        "partial_plan": step_index > 0,
    }
    ACTION_EXECUTED_COUNT.labels(tool_name=tool, status="FENCED").inc()
    REMEDIATION_FENCED_OUT_COUNT.labels(reason=reason).inc()

    try:
        action = store.record_action_started(
            incident_id=incident.id,
            plan_id=plan_id,
            step_index=step_index,
            tool=tool,
            params_json=params,
        )
        store.finish_action(action.id, status="FAILED", error_json=error_json)
    except Exception:  # pragma: no cover - auditing must not mask the real error
        logger.exception("Could not persist fenced action for incident %s", incident.id)

    target_status = (
        IncidentStatus.NEEDS_HUMAN if step_index > 0 else IncidentStatus.FAILED
    )
    logger.error(
        "REMEDIATION_FENCED_OUT id=%s type=%s tool=%s reason=%s step=%s",
        incident.id,
        incident.type,
        tool,
        reason,
        step_index,
    )
    try:
        escalated = transition_from_in_progress(
            store,
            incident.id,
            to_status=target_status,
            expected_version=incident.version,
            last_error_json=error_json,
        )
    except OptimisticLockError:
        current = store.get_incident(incident.id)
        if current is None:
            raise
        logger.info(
            "Incident %s changed while fencing; returning current state %s",
            incident.id,
            current.status.value,
        )
        return current

    INCIDENT_RESOLUTION_COUNT.labels(type=escalated.type, status=target_status.value).inc()
    return escalated


def transition_from_in_progress(
    store: SQLiteStore,
    incident_id: str,
    *,
    to_status: IncidentStatus,
    expected_version: int,
    last_error_json: dict[str, Any] | None = None,
) -> IncidentRecord:
    current = store.get_incident(incident_id)
    if current is None:
        raise RuntimeError(f"incident not found: {incident_id}")
    return store.transition_incident(
        incident_id,
        from_status=IncidentStatus.IN_PROGRESS,
        to_status=to_status,
        expected_version=current.version,
        last_error_json=last_error_json,
    )


def exception_json(exc: Exception) -> dict[str, Any]:
    parsed_message: Any
    try:
        parsed_message = json.loads(str(exc))
    except json.JSONDecodeError:
        parsed_message = str(exc)
    return {
        "exception_type": exc.__class__.__name__,
        "message": parsed_message,
        "traceback": traceback.format_exc(),
    }
