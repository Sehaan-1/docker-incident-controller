from __future__ import annotations

import os
import threading

import uvicorn

from agent.api.main import app
from agent.core.logs import setup_logging
from agent.core.worker import run_polling_loop, run_raft_loop
from agent.raft.env import raft_enabled
from agent.storage.sqlite_store import SQLiteStore


def main() -> int:
    setup_logging()

    stop_event = threading.Event()
    kwargs = {"store": SQLiteStore.from_env(), "stop_event": stop_event}
    worker_target = run_polling_loop
    if raft_enabled():
        worker_target = run_raft_loop
        kwargs["on_ready"] = lambda store: setattr(app.state, "raft_store", store)
    worker = threading.Thread(
        target=worker_target,
        kwargs=kwargs,
        name="incident-worker",
        daemon=True,
    )
    worker.start()

    try:
        uvicorn.run(
            app,
            host=os.environ.get("API_HOST", "0.0.0.0"),
            port=int(os.environ.get("API_PORT", "8000")),
            log_level=os.environ.get("UVICORN_LOG_LEVEL", "info"),
        )
    finally:
        stop_event.set()
        worker.join(timeout=5)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
