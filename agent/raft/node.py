"""A single Raft node: election, log replication, commit tracking and lease.

The implementation follows the Raft paper (Ongaro & Ousterhout) closely enough
to be useful, while staying in-memory and audit friendly:

* **Roles** — ``FOLLOWER`` / ``CANDIDATE`` / ``LEADER`` (plus ``STOPPED`` for
  crash simulation).
* **Elections** — randomized timeouts in ``election_timeout_range``
  (default 150–300 ms) trigger ``RequestVote``; a majority elects a leader.
* **Heartbeats** — the leader sends ``AppendEntries`` every
  ``heartbeat_interval_s`` and includes any pending log entries.
* **Commit tracking** — an entry is committed once it is replicated on
  ``N // 2 + 1`` nodes *and* belongs to the leader's current term.
* **Leader lease** — a leader that has not heard from a quorum for
  ``leader_lease_s`` steps down. Together with the fencing tokens in
  :mod:`agent.raft.fencing` this is what makes a partitioned ex-leader harmless.

The node never performs RPCs while holding its state lock, and handlers are
synchronous, so the same class works with the inline in-process transport, the
queued in-process transport (deterministic tests) and the gRPC transport
(server threads).
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable, Iterable
from enum import Enum

from agent.raft.fencing import FencingToken, NotLeaderError
from agent.raft.messages import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    LogEntry,
    RequestVoteRequest,
    RequestVoteResponse,
    is_request,
)
from agent.raft.transport import (
    InProcessTransport,
    Transport,
    dispatch_response,
    handle_request,
)

logger = logging.getLogger("agent.raft.node")

DEFAULT_ELECTION_TIMEOUT_RANGE_S = (0.150, 0.300)
DEFAULT_HEARTBEAT_INTERVAL_S = 0.050
DEFAULT_TICK_INTERVAL_S = 0.010
MAX_REPLICATION_RETRIES = 4

LeadershipListener = Callable[["RaftNode", bool, FencingToken | None], None]


class RaftState(str, Enum):
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"
    STOPPED = "STOPPED"


class RaftNode:
    """One member of a Raft cluster."""

    def __init__(
        self,
        node_id: str,
        peer_ids: Iterable[str] = (),
        transport: Transport | None = None,
        *,
        election_timeout_range: tuple[float, float] = DEFAULT_ELECTION_TIMEOUT_RANGE_S,
        heartbeat_interval_s: float = DEFAULT_HEARTBEAT_INTERVAL_S,
        tick_interval_s: float = DEFAULT_TICK_INTERVAL_S,
        leader_lease_s: float | None = None,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.monotonic,
        on_commit: Callable[[LogEntry], None] | None = None,
        initial_term: int = 0,
    ) -> None:
        peer_ids = tuple(peer_ids)
        if node_id in peer_ids:
            raise ValueError("node_id must not appear in peer_ids")
        if len(set(peer_ids)) != len(peer_ids):
            raise ValueError("peer_ids must be unique")
        low, high = election_timeout_range
        if not 0 < low <= high:
            raise ValueError("election_timeout_range must be positive and ordered")
        if heartbeat_interval_s <= 0 or tick_interval_s <= 0:
            raise ValueError("intervals must be positive")
        if leader_lease_s is None:
            # Safe by construction: a new leader cannot be elected before the
            # shortest election timeout elapses, so a lease shorter than that
            # expires before a competing leader can act.
            leader_lease_s = low
        if leader_lease_s <= 0:
            raise ValueError("leader_lease_s must be positive")

        self.node_id = node_id
        self._peers = peer_ids
        self._election_timeout_range = (low, high)
        self._heartbeat_interval_s = heartbeat_interval_s
        self._tick_interval_s = tick_interval_s
        self._leader_lease_s = leader_lease_s
        self._rng = rng or random.Random()
        self._clock = clock
        self._on_commit = on_commit

        self._lock = threading.RLock()
        self._state = RaftState.FOLLOWER
        self._current_term = initial_term
        self._voted_for: str | None = None
        self._leader_id: str | None = None
        self._log: list[LogEntry] = [LogEntry(term=0, index=0)]
        self._commit_index = 0
        self._last_applied = 0

        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._recent_acks: dict[str, float] = {}
        self._votes: set[str] = set()
        self._last_quorum_ack: float | None = None
        self._last_heartbeat_sent = 0.0
        self._election_deadline = 0.0

        self._listeners: list[LeadershipListener] = []
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

        self.transport = transport or InProcessTransport(queued=True)
        self.transport.register(self)

        with self._lock:
            self._reset_election_deadline_locked(self._clock())

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------
    @property
    def state(self) -> RaftState:
        with self._lock:
            return self._state

    @property
    def current_term(self) -> int:
        with self._lock:
            return self._current_term

    @property
    def leader_id(self) -> str | None:
        with self._lock:
            return self._leader_id

    @property
    def commit_index(self) -> int:
        with self._lock:
            return self._commit_index

    @property
    def last_applied(self) -> int:
        with self._lock:
            return self._last_applied

    @property
    def last_log_index(self) -> int:
        with self._lock:
            return len(self._log) - 1

    @property
    def last_log_term(self) -> int:
        with self._lock:
            return self._log[-1].term

    @property
    def peers(self) -> tuple[str, ...]:
        return self._peers

    @property
    def log(self) -> tuple[LogEntry, ...]:
        with self._lock:
            return tuple(self._log)

    @property
    def leader_lease_s(self) -> float:
        return self._leader_lease_s

    @property
    def quorum_size(self) -> int:
        return self._quorum()

    def is_leader(self) -> bool:
        """True only while this node is leader *and* its quorum lease is valid."""
        with self._lock:
            if self._state is not RaftState.LEADER:
                return False
            return self._lease_valid_locked(self._clock())

    def fencing_token(self) -> FencingToken:
        """Return the token for the current leadership epoch.

        Raises :class:`NotLeaderError` if this node is not the active,
        lease-holding leader.
        """
        with self._lock:
            if not self.is_leader():
                raise NotLeaderError(
                    f"node {self.node_id} is not the active leader "
                    f"(state={self._state.value}, term={self._current_term})"
                )
            return FencingToken(term=self._current_term, index=self.last_log_index)

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "node_id": self.node_id,
                "state": self._state.value,
                "term": self._current_term,
                "leader_id": self._leader_id,
                "commit_index": self._commit_index,
                "last_log_index": self.last_log_index,
                "last_log_term": self._log[-1].term,
                "is_leader": self.is_leader(),
                "voted_for": self._voted_for,
            }

    # ------------------------------------------------------------------
    # Leadership listeners
    # ------------------------------------------------------------------
    def add_leadership_listener(self, listener: LeadershipListener) -> None:
        """Register a callback invoked on every leader acquire/lose transition."""
        with self._lock:
            self._listeners.append(listener)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        """Start the background ticker that drives timers and message delivery."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            if self._state is RaftState.STOPPED:
                self._state = RaftState.FOLLOWER
                self._reset_election_deadline_locked(self._clock())
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run, name=f"raft-{self.node_id}", daemon=True
            )
        self._thread.start()

    def stop(self) -> None:
        """Stop the node (crash simulation). The node can be restarted."""
        with self._lock:
            was_leader = self._state is RaftState.LEADER
            term = self._current_term
            self._state = RaftState.STOPPED
            self._leader_id = None
            self._last_quorum_ack = None
            thread, self._thread = self._thread, None
        self._stop_event.set()
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.0)
        if was_leader:
            logger.warning("RAFT_LEADER_STOPPED node=%s term=%s", self.node_id, term)
            self._notify_listeners(False)

    def _run(self) -> None:
        while not self._stop_event.wait(self._tick_interval_s):
            try:
                self.tick()
            except Exception:  # pragma: no cover - defensive
                logger.exception("RAFT_TICK_FAILED node=%s", self.node_id)

    # ------------------------------------------------------------------
    # Timer / message pump
    # ------------------------------------------------------------------
    def tick(self, now: float | None = None) -> None:
        """Advance timers and process queued messages. Safe to call manually."""
        current = self._clock() if now is None else now

        for envelope in self.transport.drain(self.node_id):
            try:
                if is_request(envelope.message):
                    response = handle_request(self, envelope.message)
                    self.transport.deliver(self.node_id, envelope.src, response)
                else:
                    dispatch_response(self, envelope.src, envelope.message)
            except Exception:  # pragma: no cover - defensive
                logger.exception("RAFT_MESSAGE_FAILED node=%s", self.node_id)

        with self._lock:
            if self._state is RaftState.STOPPED:
                return
            campaign = False
            heartbeat = False
            if self._state is RaftState.LEADER:
                if not self._lease_valid_locked(current):
                    self._step_down_locked("leader lease expired")
                elif (current - self._last_heartbeat_sent) >= self._heartbeat_interval_s:
                    self._last_heartbeat_sent = current
                    heartbeat = True
            elif current >= self._election_deadline:
                self._start_election_locked(current)
                campaign = self._state is RaftState.CANDIDATE

        if campaign:
            for peer in self._peers:
                self._send_request_vote(peer)
        elif heartbeat:
            for peer in self._peers:
                self._send_append_entries(peer)

    # ------------------------------------------------------------------
    # Client interface
    # ------------------------------------------------------------------
    def submit(self, command: bytes | str) -> int:
        """Append ``command`` to the leader's log. Returns its log index.

        The entry is replicated on the next tick; the returned index is what
        makes a remediation action's fencing token unique.
        """
        payload = command.encode("utf-8") if isinstance(command, str) else command
        with self._lock:
            if not self.is_leader():
                raise NotLeaderError(
                    f"node {self.node_id} is not the active leader "
                    f"(state={self._state.value}, term={self._current_term})"
                )
            entry = self._append_entry_locked(payload)

        for peer in self._peers:
            self._send_append_entries(peer)
        return entry.index

    def wait_for_commit(self, index: int, timeout_s: float = 5.0) -> bool:
        """Block until ``index`` is committed locally (or the timeout elapses)."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            with self._lock:
                if self._commit_index >= index:
                    return True
            time.sleep(0.005)
        with self._lock:
            return self._commit_index >= index

    # ------------------------------------------------------------------
    # RPC handlers (server side)
    # ------------------------------------------------------------------
    def handle_request_vote(self, request: RequestVoteRequest) -> RequestVoteResponse:
        with self._lock:
            if self._state is RaftState.STOPPED:
                return RequestVoteResponse(
                    term=self._current_term, vote_granted=False, voter_id=self.node_id
                )
            if request.term < self._current_term:
                return RequestVoteResponse(
                    term=self._current_term, vote_granted=False, voter_id=self.node_id
                )
            if request.term > self._current_term:
                self._become_follower_locked(
                    request.term, leader_id=None, reason="saw higher term in RequestVote"
                )

            candidate_log_is_current = (request.last_log_term, request.last_log_index) >= (
                self.last_log_term,
                len(self._log) - 1,
            )
            # A leader never votes for another candidate in its own term.
            may_vote = (
                self._voted_for in (None, request.candidate_id)
                and self._state is not RaftState.LEADER
            )
            if may_vote and candidate_log_is_current:
                self._voted_for = request.candidate_id
                self._reset_election_deadline_locked(self._clock())
                logger.info(
                    "RAFT_VOTE_GRANTED node=%s term=%s candidate=%s",
                    self.node_id,
                    self._current_term,
                    request.candidate_id,
                )
                return RequestVoteResponse(
                    term=self._current_term, vote_granted=True, voter_id=self.node_id
                )
            return RequestVoteResponse(
                term=self._current_term, vote_granted=False, voter_id=self.node_id
            )

    def handle_append_entries(self, request: AppendEntriesRequest) -> AppendEntriesResponse:
        with self._lock:
            if self._state is RaftState.STOPPED:
                return AppendEntriesResponse(
                    term=self._current_term,
                    success=False,
                    match_index=len(self._log) - 1,
                    follower_id=self.node_id,
                )
            if request.term < self._current_term:
                return AppendEntriesResponse(
                    term=self._current_term,
                    success=False,
                    match_index=len(self._log) - 1,
                    follower_id=self.node_id,
                )
            if request.term > self._current_term:
                self._become_follower_locked(
                    request.term,
                    leader_id=request.leader_id,
                    reason="saw higher term in AppendEntries",
                )
            else:
                if self._state is not RaftState.FOLLOWER:
                    self._become_follower_locked(
                        request.term,
                        leader_id=request.leader_id,
                        reason="recognised leader in same term",
                    )
                else:
                    self._leader_id = request.leader_id
            self._reset_election_deadline_locked(self._clock())

            last_index = len(self._log) - 1
            if request.prev_log_index > last_index:
                return AppendEntriesResponse(
                    term=self._current_term,
                    success=False,
                    match_index=last_index,
                    follower_id=self.node_id,
                )
            if (
                request.prev_log_index > 0
                and self._log[request.prev_log_index].term != request.prev_log_term
            ):
                return AppendEntriesResponse(
                    term=self._current_term,
                    success=False,
                    match_index=max(0, request.prev_log_index - 1),
                    follower_id=self.node_id,
                )

            for entry in request.entries:
                if entry.index <= last_index:
                    if self._log[entry.index].term == entry.term:
                        continue  # already replicated
                    del self._log[entry.index:]
                    last_index = len(self._log) - 1
                self._log.append(entry)
                last_index = entry.index

            if request.leader_commit > self._commit_index:
                self._commit_index = min(request.leader_commit, last_index)
                self._apply_committed_locked()

            return AppendEntriesResponse(
                term=self._current_term,
                success=True,
                match_index=last_index,
                follower_id=self.node_id,
            )

    # ------------------------------------------------------------------
    # RPC handlers (client side)
    # ------------------------------------------------------------------
    def handle_request_vote_response(
        self, peer_id: str, response: RequestVoteResponse
    ) -> None:
        with self._lock:
            if response.term > self._current_term:
                self._become_follower_locked(
                    response.term, reason="candidate saw higher term in vote response"
                )
                return
            if self._state is not RaftState.CANDIDATE:
                return
            if response.term != self._current_term or not response.vote_granted:
                return
            self._votes.add(peer_id)
            if len(self._votes) >= self._quorum():
                self._become_leader_locked()

    def handle_append_entries_response(
        self, peer_id: str, response: AppendEntriesResponse
    ) -> bool:
        """Process a replication response. Returns True when a retry is needed."""
        with self._lock:
            if response.term > self._current_term:
                self._become_follower_locked(
                    response.term, reason="leader saw higher term in replication response"
                )
                return False
            if self._state is not RaftState.LEADER or response.term != self._current_term:
                return False
            if response.success:
                match = min(response.match_index, len(self._log) - 1)
                self._match_index[peer_id] = max(self._match_index.get(peer_id, 0), match)
                self._next_index[peer_id] = self._match_index[peer_id] + 1
                self._record_quorum_ack_locked(peer_id)
                self._advance_commit_locked()
                return False

            current_next = self._next_index.get(peer_id, len(self._log))
            hint = max(1, min(current_next - 1, response.match_index + 1))
            self._next_index[peer_id] = hint
            return True

    # ------------------------------------------------------------------
    # Elections and role transitions
    # ------------------------------------------------------------------
    def _start_election_locked(self, now: float) -> None:
        self._state = RaftState.CANDIDATE
        self._current_term += 1
        self._voted_for = self.node_id
        self._leader_id = None
        self._votes = {self.node_id}
        self._last_quorum_ack = None
        self._reset_election_deadline_locked(now)
        logger.info(
            "RAFT_ELECTION_STARTED node=%s term=%s", self.node_id, self._current_term
        )
        if len(self._votes) >= self._quorum():
            self._become_leader_locked()

    def _become_leader_locked(self) -> None:
        self._state = RaftState.LEADER
        self._leader_id = self.node_id
        self._votes = {self.node_id}
        last_index = len(self._log) - 1
        self._next_index = {peer: last_index + 1 for peer in self._peers}
        self._match_index = {peer: 0 for peer in self._peers}
        self._recent_acks = {}
        now = self._clock()
        self._last_quorum_ack = now
        self._last_heartbeat_sent = 0.0  # force a heartbeat on the next tick
        # Leadership marker: gives every term a unique, strictly increasing
        # (term, log_index) fencing token even before the first real action.
        self._append_entry_locked(b"")
        logger.warning(
            "RAFT_LEADER_ELECTED node=%s term=%s log_index=%s",
            self.node_id,
            self._current_term,
            len(self._log) - 1,
        )
        self._notify_listeners_locked(True)

    def _become_follower_locked(
        self, term: int, leader_id: str | None = None, *, reason: str = ""
    ) -> None:
        was_leader = self._state is RaftState.LEADER
        if term > self._current_term:
            self._current_term = term
            self._voted_for = None
        self._state = RaftState.FOLLOWER
        self._leader_id = leader_id
        self._votes.clear()
        self._next_index.clear()
        self._match_index.clear()
        self._recent_acks.clear()
        self._last_quorum_ack = None
        self._reset_election_deadline_locked(self._clock())
        if was_leader:
            logger.warning(
                "RAFT_LEADER_STEPPED_DOWN node=%s term=%s reason=%s",
                self.node_id,
                self._current_term,
                reason or "newer term observed",
            )
            self._notify_listeners_locked(False)

    def _step_down_locked(self, reason: str) -> None:
        logger.warning(
            "RAFT_LEADER_LEASE_EXPIRED node=%s term=%s reason=%s",
            self.node_id,
            self._current_term,
            reason,
        )
        self._become_follower_locked(self._current_term, reason=reason)

    # ------------------------------------------------------------------
    # Log and commit helpers
    # ------------------------------------------------------------------
    def _append_entry_locked(self, command: bytes) -> LogEntry:
        entry = LogEntry(term=self._current_term, index=len(self._log), command=command)
        self._log.append(entry)
        return entry

    def _advance_commit_locked(self) -> None:
        if self._state is not RaftState.LEADER:
            return
        new_commit = self._commit_index
        for index in range(self._commit_index + 1, len(self._log)):
            if self._log[index].term != self._current_term:
                continue  # only current-term entries are committed by counting
            replicated = 1 + sum(
                1 for peer in self._peers if self._match_index.get(peer, 0) >= index
            )
            if replicated >= self._quorum():
                new_commit = index
        if new_commit > self._commit_index:
            self._commit_index = new_commit
            self._apply_committed_locked()

    def _apply_committed_locked(self) -> None:
        while self._last_applied < self._commit_index:
            self._last_applied += 1
            entry = self._log[self._last_applied]
            if self._on_commit is None:
                continue
            try:
                self._on_commit(entry)
            except Exception:  # pragma: no cover - user callback
                logger.exception(
                    "RAFT_APPLY_FAILED node=%s index=%s", self.node_id, entry.index
                )

    # ------------------------------------------------------------------
    # Replication / election RPC senders
    # ------------------------------------------------------------------
    def _send_request_vote(self, peer_id: str) -> None:
        with self._lock:
            if self._state is not RaftState.CANDIDATE:
                return
            request = RequestVoteRequest(
                term=self._current_term,
                candidate_id=self.node_id,
                last_log_index=len(self._log) - 1,
                last_log_term=self._log[-1].term,
            )
        try:
            response = self.transport.request(self.node_id, peer_id, request)
        except Exception:  # pragma: no cover - transport failure
            logger.warning("RAFT_VOTE_RPC_FAILED node=%s peer=%s", self.node_id, peer_id)
            return
        if response is not None:
            self.handle_request_vote_response(peer_id, response)

    def _send_append_entries(self, peer_id: str, attempt: int = 0) -> None:
        with self._lock:
            if self._state is not RaftState.LEADER:
                return
            next_index = self._next_index.get(peer_id, len(self._log))
            prev_index = max(0, next_index - 1)
            prev_term = self._log[prev_index].term if prev_index < len(self._log) else 0
            entries = (
                tuple(self._log[next_index:]) if next_index < len(self._log) else ()
            )
            request = AppendEntriesRequest(
                term=self._current_term,
                leader_id=self.node_id,
                prev_log_index=prev_index,
                prev_log_term=prev_term,
                entries=entries,
                leader_commit=self._commit_index,
            )
        try:
            response = self.transport.request(self.node_id, peer_id, request)
        except Exception:  # pragma: no cover - transport failure
            logger.warning(
                "RAFT_APPEND_RPC_FAILED node=%s peer=%s", self.node_id, peer_id
            )
            return
        if response is None:
            return
        retry = self.handle_append_entries_response(peer_id, response)
        if retry and attempt < MAX_REPLICATION_RETRIES:
            self._send_append_entries(peer_id, attempt + 1)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------
    def _quorum(self) -> int:
        return (len(self._peers) + 1) // 2 + 1

    def _reset_election_deadline_locked(self, now: float) -> None:
        self._election_deadline = now + self._rng.uniform(*self._election_timeout_range)

    def _lease_valid_locked(self, now: float) -> bool:
        if self._last_quorum_ack is None:
            return False
        return (now - self._last_quorum_ack) <= self._leader_lease_s

    def _record_quorum_ack_locked(self, peer_id: str) -> None:
        now = self._clock()
        self._recent_acks[peer_id] = now
        fresh = sum(1 for ts in self._recent_acks.values() if (now - ts) <= self._leader_lease_s)
        if 1 + fresh >= self._quorum():
            self._last_quorum_ack = now

    def _notify_listeners_locked(self, is_leader: bool) -> None:
        token = (
            FencingToken(term=self._current_term, index=len(self._log) - 1)
            if is_leader
            else None
        )
        for listener in list(self._listeners):
            self._invoke_listener(listener, is_leader, token)

    def _notify_listeners(self, is_leader: bool) -> None:
        with self._lock:
            self._notify_listeners_locked(is_leader)

    def _invoke_listener(
        self, listener: LeadershipListener, is_leader: bool, token: FencingToken | None
    ) -> None:
        try:
            listener(self, is_leader, token)
        except Exception:  # pragma: no cover - listener isolation
            logger.exception("RAFT_LISTENER_FAILED node=%s", self.node_id)


def majority(node_count: int) -> int:
    """Quorum size ``N // 2 + 1`` used throughout the module and tests."""
    if node_count <= 0:
        raise ValueError("node_count must be positive")
    return node_count // 2 + 1
