from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from prometheus_client import make_asgi_app

from agent.models.incident import ActionRecord, IncidentRecord, IncidentStatus, ObservationRecord
from agent.raft.env import raft_enabled
from agent.raft.fencing import NotLeaderError
from agent.storage.sqlite_store import SQLiteStore
from agent.storage.store import Store

logger = logging.getLogger("agent.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.raft = raft_enabled()
    if not app.state.raft:
        store = SQLiteStore.from_env()
        store.initialize()
        recovered = store.mark_in_progress_needs_human()
        if recovered:
            logger.error(
                "Recovered %s incident(s) left IN_PROGRESS; marked NEEDS_HUMAN",
                recovered,
            )
        app.state.store = store
    yield


app = FastAPI(
    title="Docker Incident Controller",
    version="0.1.0",
    description="Read-only incident API for the local self-healing demo.",
    lifespan=lifespan,
)
app.mount("/metrics", make_asgi_app())


def get_store(request: Request) -> Store:
    state = request.app.state
    if not state.raft:
        return state.store
    store = getattr(state, "raft_store", None)
    if store is None:
        raise HTTPException(503, "Raft node not ready")
    try:
        store.node.read_index()
    except NotLeaderError as exc:
        raise HTTPException(
            503, {"message": str(exc), "leader": store.node.leader_id}, headers={"Retry-After": "1"}
        ) from exc
    return store


StoreDep = Annotated[Store, Depends(get_store)]


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/incidents", response_model=list[IncidentRecord])
def list_incidents(
    store: StoreDep,
    status: Annotated[IncidentStatus | None, Query()] = None,
) -> list[IncidentRecord]:
    return store.list_incidents(status=status)


@app.get("/incidents/{incident_id}", response_model=IncidentRecord)
def get_incident(incident_id: str, store: StoreDep) -> IncidentRecord:
    incident = store.get_incident(incident_id)
    if incident is None:
        raise HTTPException(status_code=404, detail="incident not found")
    return incident


@app.get("/actions", response_model=list[ActionRecord])
def list_actions(
    store: StoreDep,
    incident_id: Annotated[str | None, Query()] = None,
) -> list[ActionRecord]:
    return store.list_actions(incident_id=incident_id)


@app.get("/observations", response_model=list[ObservationRecord])
def list_observations(
    store: StoreDep,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> list[ObservationRecord]:
    return store.list_observations(limit=limit)
