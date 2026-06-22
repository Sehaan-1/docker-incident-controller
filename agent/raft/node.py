"""A single Raft node: election, log replication, commit tracking and lease.

The implementation follows the Raft paper (Ongaro & Ousterhout) closely enough
to be useful, with optional durable storage:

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
from contextlib import contextmanager
from enum import Enum
from pathlib import Path

from agent.core.metrics import (
    RAFT_ELECTIONS_TOTAL,
    RAFT_SNAPSHOT_DURATION_SECONDS,
    initialize_raft_metrics,
    update_raft_metrics,
)
from agent.raft.fencing import FencingToken, NotLeaderError
from agent.raft.messages import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    InstallSnapshotRequest,
    LogEntry,
    RequestVoteRequest,
    RequestVoteResponse,
    is_request,
)
from agent.raft.snapshot import Snapshot
from agent.raft.transport import (
    InProcessTransport,
    Transport,
    dispatch_response,
    handle_request,
)
from agent.raft.wal import WAL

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
        leadership_command: Callable[[], bytes] | None = None,
        data_dir: Path | str | None = None,
        snapshot_threshold: int = 1000,
        save_state: Callable[[], bytes] | None = None,
        restore_state: Callable[[bytes], None] | None = None,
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
        self._leadership_command = leadership_command

        self._lock = threading.RLock()
        self._state = RaftState.FOLLOWER
        self._current_term = initial_term
        self._voted_for: str | None = None
        self._leader_id: str | None = None
        self._last_leader_contact: float | None = None
        self._known_leader_commit_index = 0
        self._known_leader_last_log_index = 0
        self._known_leader_quorum_acks = 0
        self._known_leader_quorum_available = False
        self._log: list[LogEntry] = [LogEntry(term=0, index=0)]
        self._commit_index = 0
        self._last_applied = 0
        self._last_quorum_ack: float | None = None

        if snapshot_threshold < 1 or (save_state is None) != (restore_state is None):
            raise ValueError("invalid snapshot configuration")
        self._failed = False
        self._save_state = save_state
        self._restore_state = restore_state
        self._threshold = snapshot_threshold
        self._snapshot = b""
        self._wal = WAL(data_dir) if data_dir is not None else None
        if self._wal:
            recovered = self._wal.recover()
            self._current_term = max(initial_term, recovered.term)
            self._voted_for = recovered.vote if self._current_term == recovered.term else None
            if initial_term > recovered.term:
                self._wal.append(term=initial_term, vote=None)
            self._log = recovered.log
            self._snapshot = recovered.snapshot
            if self._snapshot:
                if not restore_state:
                    raise ValueError("snapshot requires a state machine")
                restore_state(recovered.state)
            self._last_applied = self._base
            self._commit_index = recovered.commit
            self._apply_committed_locked()

        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._recent_acks: dict[str, float] = {}
        self._votes: set[str] = set()
        self._last_heartbeat_sent = 0.0
        self._election_deadline = 0.0

        self._listeners: list[LeadershipListener] = []
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        # Counts local LEADER acquisitions. Lets an operator (or the chaos
        # harness) tell two leadership epochs in one term apart, e.g. the
        # original leader re-elected after a healed partition.
        self._leadership_generation = 0

        self.transport = transport or InProcessTransport(queued=True)
        self.transport.register(self)

        initialize_raft_metrics(self.node_id)
        with self._lock:
            self._reset_election_deadline_locked(self._clock())
            self._update_metrics_locked()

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
            return self._log[-1].index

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
    def leadership_generation(self) -> int:
        """How many times this process has become leader.

        A re-elected leader in the same term keeps the same ``current_term`` but
        gets a new generation, which is what the chaos harness uses to attribute
        remediation actions to one leadership epoch.
        """
        with self._lock:
            return self._leadership_generation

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

    def cluster_status(self) -> dict[str, object]:
        """Return this node's live, read-only view of cluster health.

        Leaders report acknowledgements and per-peer log lag from their current
        replication state. Followers report the most recent leader health view
        piggy-backed on AppendEntries, along with their lag from that leader.
        No quorum read or write is performed, so followers can always serve it.
        """
        now = self._clock()
        with self._lock:
            self._update_metrics_locked(now)
            last_log_index = self._log[-1].index
            is_leader = self._state is RaftState.LEADER and self._lease_valid_locked(now)
            peer_replication: list[dict[str, object]] = []
            leader_contact_fresh = False

            if self._state is RaftState.LEADER:
                quorum_acks, quorum_available = self._quorum_report_locked(now)
                leader_commit_index = self._commit_index
                leader_last_log_index = last_log_index
                replication_lags = []
                commit_lags = []
                for peer_id in self._peers:
                    match_index = self._match_index.get(peer_id, 0)
                    last_ack = self._recent_acks.get(peer_id)
                    ack_age = None if last_ack is None else max(0.0, now - last_ack)
                    reachable = ack_age is not None and ack_age <= self._leader_lease_s
                    lag = max(0, last_log_index - match_index)
                    replication_lags.append(lag)
                    commit_lags.append(max(0, self._commit_index - match_index))
                    peer_replication.append(
                        {
                            "node_id": peer_id,
                            "match_index": match_index,
                            "replication_lag": lag,
                            "reachable": reachable,
                            "last_ack_age_seconds": ack_age,
                        }
                    )
                replication_lag = max(replication_lags, default=0)
                commit_lag = max(commit_lags, default=0)
                leader_contact_age = None
            else:
                leader_commit_index = self._known_leader_commit_index
                leader_last_log_index = self._known_leader_last_log_index
                leader_contact_age = (
                    None
                    if self._last_leader_contact is None
                    else max(0.0, now - self._last_leader_contact)
                )
                leader_contact_fresh = (
                    self._leader_id is not None and now < self._election_deadline
                )
                quorum_acks = self._known_leader_quorum_acks if leader_contact_fresh else 0
                quorum_available = bool(
                    leader_contact_fresh and self._known_leader_quorum_available
                )
                replication_lag = max(0, leader_last_log_index - last_log_index)
                commit_lag = max(0, leader_commit_index - self._commit_index)

            healthy = bool(
                quorum_available
                and (
                    is_leader
                    or (self._state is RaftState.FOLLOWER and leader_contact_fresh)
                )
            )
            return {
                "enabled": True,
                "node_id": self.node_id,
                "state": self._state.value,
                "term": self._current_term,
                "leader_id": self._leader_id,
                "is_leader": is_leader,
                "healthy": healthy,
                "cluster_size": len(self._peers) + 1,
                "quorum_size": self._quorum(),
                "quorum_acknowledgements": quorum_acks,
                "quorum_available": quorum_available,
                "commit_index": self._commit_index,
                "last_applied": self._last_applied,
                "last_log_index": last_log_index,
                "leader_commit_index": leader_commit_index,
                "leader_last_log_index": leader_last_log_index,
                "replication_lag": replication_lag,
                "commit_lag": commit_lag,
                "last_leader_contact_age_seconds": leader_contact_age,
                "peer_replication": peer_replication,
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
            if self._failed:
                raise RuntimeError("storage failed; restart from disk")
            if self._thread is not None and self._thread.is_alive():
                return
            if self._state is RaftState.STOPPED:
                self._state = RaftState.FOLLOWER
                self._reset_election_deadline_locked(self._clock())
            self._update_metrics_locked()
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
            self._last_leader_contact = None
            self._known_leader_commit_index = 0
            self._known_leader_last_log_index = 0
            self._known_leader_quorum_acks = 0
            self._known_leader_quorum_available = False
            self._last_quorum_ack = None
            self._update_metrics_locked()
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
            self._update_metrics_locked(current)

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

        Asynchronous interface for consensus clients. The incident pipeline
        uses submit_committed so local append alone never signals success.
        """
        return self._propose(command).index

    def _propose(self, command: bytes | str) -> LogEntry:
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
        return entry

    def submit_committed(self, command: bytes | str) -> int:
        entry = self._propose(command)
        committed = self.wait_for_commit(entry.index)
        with self._lock:
            if not committed or self._current_term != entry.term or not self.is_leader():
                raise NotLeaderError("leadership lost or quorum unavailable")
            return entry.index

    def read_index(self) -> int:
        """Only count synchronous replies to this read's fresh heartbeat.

        The current-term marker must already be committed to cover entries
        committed by the previous leader. Apply is synchronous under _lock.
        """
        with self._lock:
            term = self._current_term
            entry = self._at(self._commit_index)
            if not self.is_leader() or entry.term != term:
                raise NotLeaderError("no committed leader marker")
            quorum_acks, quorum_available = self._quorum_report_locked(self._clock())
            heartbeat = AppendEntriesRequest(
                term,
                self.node_id,
                entry.index,
                entry.term,
                leader_commit=entry.index,
                leader_last_log_index=self._log[-1].index,
                leader_quorum_acks=quorum_acks,
                leader_quorum_available=quorum_available,
            )
        votes = 1
        for peer in self._peers:
            try:
                response = self.transport.request(self.node_id, peer, heartbeat)
            except Exception:
                logger.warning("RAFT_READ_RPC_FAILED node=%s peer=%s", self.node_id, peer)
                continue
            if response is None:
                continue
            self.handle_append_entries_response(peer, response)
            if response.term == term and response.success:
                votes += 1
                if votes >= self._quorum():
                    break
        with self._lock:
            if votes < self._quorum() or not self.is_leader() or term != self._current_term:
                raise NotLeaderError("ReadIndex quorum unavailable")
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
                self._log[-1].index,
            )
            # A leader never votes for another candidate in its own term.
            may_vote = (
                self._voted_for in (None, request.candidate_id)
                and self._state is not RaftState.LEADER
            )
            if may_vote and candidate_log_is_current:
                self._persist(term=request.term, vote=request.candidate_id)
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
                    match_index=self._log[-1].index,
                    follower_id=self.node_id,
                )
            if request.term < self._current_term:
                return AppendEntriesResponse(
                    term=self._current_term,
                    success=False,
                    match_index=self._log[-1].index,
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
            contact_time = self._clock()
            self._reset_election_deadline_locked(contact_time)
            self._last_leader_contact = contact_time
            self._known_leader_commit_index = max(
                self._known_leader_commit_index, request.leader_commit
            )
            self._known_leader_last_log_index = max(
                request.leader_last_log_index,
                request.prev_log_index + len(request.entries),
            )
            self._known_leader_quorum_acks = request.leader_quorum_acks
            self._known_leader_quorum_available = request.leader_quorum_available

            last_index = self._log[-1].index
            prev = request.prev_log_index
            if (
                prev < self._base
                or prev > last_index
                or self._at(prev).term != request.prev_log_term
            ):
                hint = self._base if prev < self._base else min(last_index, max(0, prev - 1))
                return AppendEntriesResponse(self._current_term, False, hint, self.node_id)

            matched = prev + len(request.entries)
            if any(e.index != prev + i for i, e in enumerate(request.entries, 1)):
                raise ValueError("non-contiguous AppendEntries")
            for i, entry in enumerate(request.entries):
                if entry.index <= last_index and self._at(entry.index).term == entry.term:
                    continue
                if entry.index <= self._commit_index:
                    raise ValueError("cannot overwrite committed entries")
                suffix = request.entries[i:]
                self._persist(entries=suffix)
                self._log[entry.index - self._base :] = suffix
                break
            # A heartbeat proves nothing about a follower's extra suffix.
            self._commit_locked(min(request.leader_commit, matched))
            return AppendEntriesResponse(self._current_term, True, matched, self.node_id)

    def handle_install_snapshot(self, request: InstallSnapshotRequest) -> AppendEntriesResponse:
        started = time.perf_counter()
        try:
            with self._lock:
                if self._state is RaftState.STOPPED or request.term < self._current_term:
                    return AppendEntriesResponse(
                        self._current_term, False, self._base, self.node_id
                    )
                self._become_follower_locked(
                    request.term, request.leader_id, reason="InstallSnapshot"
                )
                snap = Snapshot.decode(request.snapshot)
                if not self._restore_state or snap.term > request.term:
                    return AppendEntriesResponse(
                        self._current_term, False, self._base, self.node_id
                    )
                self._last_leader_contact = self._clock()
                self._known_leader_commit_index = max(self._known_leader_commit_index, snap.index)
                self._known_leader_last_log_index = max(
                    self._known_leader_last_log_index, snap.index
                )
                if snap.index > self._commit_index:
                    with self._storage_guard():
                        self._replace_prefix(snap, request.snapshot)
                        self._restore_state(snap.state)
                        self._commit_index = self._last_applied = snap.index
                self._update_metrics_locked()
                return AppendEntriesResponse(self._current_term, True, snap.index, self.node_id)
        finally:
            RAFT_SNAPSHOT_DURATION_SECONDS.labels(node_id=self.node_id).observe(
                time.perf_counter() - started
            )

    # ------------------------------------------------------------------
    # RPC handlers (client side)
    # ------------------------------------------------------------------
    def handle_request_vote_response(self, peer_id: str, response: RequestVoteResponse) -> None:
        with self._lock:
            if self._state is RaftState.STOPPED:
                return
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

    def handle_append_entries_response(self, peer_id: str, response: AppendEntriesResponse) -> bool:
        """Process a replication response. Returns True when a retry is needed."""
        with self._lock:
            if self._state is RaftState.STOPPED:
                return False
            if response.term > self._current_term:
                self._become_follower_locked(
                    response.term, reason="leader saw higher term in replication response"
                )
                return False
            if self._state is not RaftState.LEADER or response.term != self._current_term:
                return False
            if response.success:
                match = min(response.match_index, self._log[-1].index)
                self._match_index[peer_id] = max(self._match_index.get(peer_id, 0), match)
                self._next_index[peer_id] = self._match_index[peer_id] + 1
                self._record_quorum_ack_locked(peer_id)
                self._advance_commit_locked()
                return False

            current_next = self._next_index.get(peer_id, self.last_log_index + 1)
            # A follower compacted past prev_log_index may hint forward.
            # Probe that boundary, but don't count it until a successful RPC.
            hint = min(self.last_log_index + 1, max(1, response.match_index + 1))
            if hint == current_next:
                hint = max(1, current_next - 1)
            self._next_index[peer_id] = hint
            return True

    # ------------------------------------------------------------------
    # Elections and role transitions
    # ------------------------------------------------------------------
    def _start_election_locked(self, now: float) -> None:
        self._state = RaftState.CANDIDATE
        self._persist(term=self._current_term + 1, vote=self.node_id)
        self._current_term += 1
        RAFT_ELECTIONS_TOTAL.labels(node_id=self.node_id).inc()
        self._voted_for = self.node_id
        self._leader_id = None
        self._last_leader_contact = None
        self._known_leader_commit_index = 0
        self._known_leader_last_log_index = 0
        self._known_leader_quorum_acks = 0
        self._known_leader_quorum_available = False
        self._votes = {self.node_id}
        self._last_quorum_ack = None
        self._reset_election_deadline_locked(now)
        logger.info("RAFT_ELECTION_STARTED node=%s term=%s", self.node_id, self._current_term)
        if len(self._votes) >= self._quorum():
            self._become_leader_locked()
        self._update_metrics_locked(now)

    def _become_leader_locked(self) -> None:
        election_voters = self._votes - {self.node_id}
        self._state = RaftState.LEADER
        self._leadership_generation += 1
        self._leader_id = self.node_id
        self._last_leader_contact = None
        self._votes = {self.node_id}
        last_index = self._log[-1].index
        self._next_index = {peer: last_index + 1 for peer in self._peers}
        self._match_index = {peer: 0 for peer in self._peers}
        now = self._clock()
        # Votes that elected this leader are a fresh quorum acknowledgement for
        # the initial leader lease; AppendEntries responses take over afterward.
        self._recent_acks = {peer: now for peer in election_voters if peer in self._peers}
        self._last_quorum_ack = now
        self._last_heartbeat_sent = 0.0  # force a heartbeat on the next tick
        # Leadership marker: gives every term a unique, strictly increasing
        # (term, log_index) fencing token even before the first real action.
        self._append_entry_locked(self._leadership_command() if self._leadership_command else b"")
        logger.warning(
            "RAFT_LEADER_ELECTED node=%s term=%s log_index=%s",
            self.node_id,
            self._current_term,
            self._log[-1].index,
        )
        self._notify_listeners_locked(True)
        self._update_metrics_locked(now)

    def _become_follower_locked(
        self, term: int, leader_id: str | None = None, *, reason: str = ""
    ) -> None:
        was_leader = self._state is RaftState.LEADER
        if term > self._current_term:
            self._persist(term=term, vote=None)
            self._current_term = term
            self._voted_for = None
            self._last_leader_contact = None
            self._known_leader_commit_index = 0
            self._known_leader_last_log_index = 0
            self._known_leader_quorum_acks = 0
            self._known_leader_quorum_available = False
        self._state = RaftState.FOLLOWER
        self._leader_id = leader_id
        if leader_id is None:
            self._last_leader_contact = None
            self._known_leader_commit_index = 0
            self._known_leader_last_log_index = 0
            self._known_leader_quorum_acks = 0
            self._known_leader_quorum_available = False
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
        self._update_metrics_locked()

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
        entry = LogEntry(term=self._current_term, index=self.last_log_index + 1, command=command)
        self._persist(entries=[entry])
        self._log.append(entry)
        if not self._peers:
            self._advance_commit_locked()
        return entry

    def _advance_commit_locked(self) -> None:
        if self._state is not RaftState.LEADER:
            return
        new_commit = self._commit_index
        for index in range(self._commit_index + 1, self.last_log_index + 1):
            if self._at(index).term != self._current_term:
                continue  # only current-term entries are committed by counting
            replicated = 1 + sum(
                1 for peer in self._peers if self._match_index.get(peer, 0) >= index
            )
            if replicated >= self._quorum():
                new_commit = index
        self._commit_locked(new_commit)

    @property
    def _base(self) -> int:
        return self._log[0].index

    def _at(self, index: int) -> LogEntry:
        return self._log[index - self._base]

    @contextmanager
    def _storage_guard(self):
        try:
            yield
        except Exception:
            # An unsuccessful fsync has unknown outcome. Never acknowledge a
            # later RPC or serve reads until a fresh process replays the WAL.
            self._failed = True
            self._state = RaftState.STOPPED
            self._update_metrics_locked()
            raise

    def _persist(self, **fields) -> None:
        if self._wal:
            with self._storage_guard():
                self._wal.append(**fields)

    def _commit_locked(self, index: int) -> None:
        if index > self._commit_index:
            self._persist(commit=index)
            self._commit_index = index
            self._apply_committed_locked()
            self._update_metrics_locked()

    def _apply_committed_locked(self) -> None:
        with self._storage_guard():
            while self._last_applied < self._commit_index:
                entry = self._at(self._last_applied + 1)
                if self._on_commit:
                    self._on_commit(entry)
                self._last_applied = entry.index
            if self._save_state and self._last_applied - self._base >= self._threshold:
                index = self._last_applied
                started = time.perf_counter()
                try:
                    snap = Snapshot(index, self._at(index).term, self._save_state())
                    self._replace_prefix(snap, snap.encode())
                finally:
                    RAFT_SNAPSHOT_DURATION_SECONDS.labels(node_id=self.node_id).observe(
                        time.perf_counter() - started
                    )

    def _replace_prefix(self, snap: Snapshot, encoded: bytes) -> None:
        suffix = []
        if snap.index <= self.last_log_index and self._at(snap.index).term == snap.term:
            suffix = self._log[snap.index - self._base + 1 :]
        if self._wal:
            self._wal.compact(encoded, self._current_term, self._voted_for, snap.index, suffix)
        self._log = [LogEntry(snap.term, snap.index), *suffix]
        self._snapshot = encoded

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
                last_log_index=self._log[-1].index,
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
            next_index = self._next_index.get(peer_id, self.last_log_index + 1)
            if next_index <= self._base:
                request = InstallSnapshotRequest(self._current_term, self.node_id, self._snapshot)
            else:
                prev = self._at(next_index - 1)
                quorum_acks, quorum_available = self._quorum_report_locked(self._clock())
                request = AppendEntriesRequest(
                    self._current_term,
                    self.node_id,
                    prev.index,
                    prev.term,
                    tuple(self._log[next_index - self._base :]),
                    self._commit_index,
                    leader_last_log_index=self._log[-1].index,
                    leader_quorum_acks=quorum_acks,
                    leader_quorum_available=quorum_available,
                )
        try:
            response = self.transport.request(self.node_id, peer_id, request)
        except Exception:  # pragma: no cover - transport failure
            logger.warning("RAFT_APPEND_RPC_FAILED node=%s peer=%s", self.node_id, peer_id)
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

    def _quorum_report_locked(self, now: float) -> tuple[int, bool]:
        if self._state is RaftState.LEADER:
            fresh_peers = sum(
                1
                for acknowledged_at in self._recent_acks.values()
                if (now - acknowledged_at) <= self._leader_lease_s
            )
            acknowledgements = 1 + fresh_peers
            return (
                acknowledgements,
                acknowledgements >= self._quorum() and self._lease_valid_locked(now),
            )
        acknowledgements = len(self._votes)
        return acknowledgements, acknowledgements >= self._quorum()

    def _update_metrics_locked(self, now: float | None = None) -> None:
        current = self._clock() if now is None else now
        update_raft_metrics(
            self.node_id,
            term=self._current_term,
            is_leader=(self._state is RaftState.LEADER and self._lease_valid_locked(current)),
            commit_index=self._commit_index,
        )

    def _reset_election_deadline_locked(self, now: float) -> None:
        self._election_deadline = now + self._rng.uniform(*self._election_timeout_range)

    def _lease_valid_locked(self, now: float) -> bool:
        if not self._peers:
            return True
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
            FencingToken(term=self._current_term, index=self._log[-1].index) if is_leader else None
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
