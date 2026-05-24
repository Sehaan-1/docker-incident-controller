"""Fencing tokens for safe remediation.

A Raft cluster guarantees that at most one leader exists per term, but a
*partitioned* ex-leader does not learn about its demotion until it can talk to
the cluster again.  Without protection such a zombie could restart a container
that the new leader is already repairing, or replay a plan twice.

The standard fix is a **fencing token**: a monotonically increasing value issued
by the consensus layer that every resource write must carry.  Here the token is
``(term, log_index)``:

* ``term``       — the Raft term of the leader that issued the action.
* ``log_index``  — the position of the action's entry in the replicated log.

Both only ever increase, so tokens compare lexicographically.  A shared
:class:`FencingAuthority` records the highest token it has seen and rejects
anything older (:class:`StaleFencingToken`).  A zombie leader from term ``T`` can
therefore never act after a leader from term ``T+1`` has issued its first action,
no matter how long the partition lasts.

The authority is deliberately pluggable: the demo uses the shared SQLite store
(:class:`SQLiteFencingAuthority`), while a production deployment would point the
same interface at etcd, Postgres, or the container runtime itself.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from agent.storage.sqlite_store import SQLiteStore


@dataclass(frozen=True, order=True)
class FencingToken:
    """Monotonic ``(term, log_index)`` credential attached to a remediation."""

    term: int
    index: int

    def __post_init__(self) -> None:
        if self.term < 0 or self.index < 0:
            raise ValueError("fencing token components must be non-negative")

    def as_dict(self) -> dict[str, int]:
        return {"term": self.term, "index": self.index}

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> FencingToken:
        return cls(term=int(value["term"]), index=int(value["index"]))

    def __str__(self) -> str:  # pragma: no cover - trivial formatting
        return f"{self.term}:{self.index}"


class FencingError(RuntimeError):
    """Base class for failures that must abort a remediation action."""


class NotLeaderError(FencingError):
    """Raised when a node that is not the active leader tries to act."""


class StaleFencingToken(FencingError):
    """Raised when a token is older than the highest token already observed."""


@runtime_checkable
class FencingAuthority(Protocol):
    """Shared high-water mark that validates remediation tokens."""

    def acquire(self, token: FencingToken, *, action_id: str | None = None) -> None:
        """Advance the watermark to ``token``.

        Raises :class:`StaleFencingToken` when ``token`` is older than the
        watermark (i.e. some newer leader already acted).
        """

    def watermark(self) -> FencingToken | None:
        """Return the highest token accepted so far, if any."""


class InMemoryFencingAuthority:
    """Thread-safe, process-local fencing authority (tests and single-node)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._watermark: FencingToken | None = None
        self.accepted: list[tuple[FencingToken, str | None]] = []

    def acquire(self, token: FencingToken, *, action_id: str | None = None) -> None:
        with self._lock:
            if self._watermark is not None and token < self._watermark:
                raise StaleFencingToken(
                    f"fencing token {token} is older than watermark {self._watermark}"
                )
            self._watermark = token
            self.accepted.append((token, action_id))

    def watermark(self) -> FencingToken | None:
        with self._lock:
            return self._watermark


class SQLiteFencingAuthority:
    """Fencing authority backed by the shared incident SQLite store.

    The compare-and-swap lives in SQLite (``advance_fencing_watermark``), so the
    check is atomic even when several agent replicas share the database.
    """

    def __init__(self, store: SQLiteStore) -> None:
        self.store = store

    def acquire(self, token: FencingToken, *, action_id: str | None = None) -> None:
        advanced = self.store.advance_fencing_watermark(token.term, token.index)
        if not advanced:
            current = self.watermark()
            raise StaleFencingToken(
                f"fencing token {token} is older than watermark {current}"
                + (f" (action {action_id})" if action_id else "")
            )

    def watermark(self) -> FencingToken | None:
        row = self.store.get_fencing_watermark()
        if row is None:
            return None
        return FencingToken(term=row[0], index=row[1])
