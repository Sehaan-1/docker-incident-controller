"""Drive a real, in-process five-node Raft cluster through chaos scenarios.

Each replica is a full :class:`~agent.storage.raft_store.RaftStore` (WAL on
disk, real incident projection) plus the *real* remediation orchestrator and
executor, wired to the dirty-network :class:`~agent.chaos.network.NetworkModel`
and the fake sandbox.  The harness only steers concurrency and faults; it never
touches the Raft log or the state machine, so every invariant it checks is a
property of the production code path.

Concurrency model
-----------------
Production replicas are separate processes: every node has its own ticker
thread, and the leader-only pipeline runs on its own cadence.  The harness
mirrors that exactly — :meth:`RaftNode.start` gives each node its ticker thread,
a single delivery thread advances the network clock, and the scenario thread
runs one gated pipeline pass per replica per step (the same order
``RemediationOrchestrator.run_polling_loop`` uses).  Without this, a leader
blocked in ``submit_committed`` would never drain its inbox and every propose
would time out, which is an artefact of a single-threaded test, not of Raft.

Faults are injected only through the network model and node lifecycle
(``stop``/``start``), so the safety story stays honest: the cluster is never
patched up to make an invariant pass.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from agent.chaos.consistency import convergence_report
from agent.chaos.network import CLEAN, NetworkModel, NetworkProfile
from agent.chaos.sandbox import FakeSandbox
from agent.chaos.trace import Trace
from agent.core.worker import build_orchestrator
from agent.raft.fencing import FencingError, NotLeaderError, SQLiteFencingAuthority
from agent.raft.leadership import (
    RaftLeadershipGate,
    RaftRemediationFence,
    leadership_listener,
)
from agent.raft.node import RaftState
from agent.storage.raft_store import RaftStore
from agent.storage.sqlite_store import SQLiteStore
from agent.tools import allowlist


@dataclass
class Replica:
    """One axis of the cluster: consensus node, store, orchestrator."""

    node_id: str
    store: RaftStore
    orchestrator: Any = None

    @property
    def node(self):
        return self.store.node

    @property
    def state(self) -> RaftState:
        return self.node.state

    def run_pipeline_pass(self) -> list[Any]:
        """One deterministic pipeline pass, mirroring ``run_polling_loop``."""
        if not self.orchestrator.is_leader():
            return []
        self.orchestrator.run_pass()
        return self.orchestrator.process_ready_incidents()


@dataclass
class ClusterConfig:
    node_ids: tuple[str, ...] = ("agent-1", "agent-2", "agent-3", "agent-4", "agent-5")
    election_timeout_range_s: tuple[float, float] = (0.150, 0.300)
    heartbeat_interval_s: float = 0.050
    tick_interval_s: float = 0.003
    network: NetworkProfile = field(default_factory=lambda: CLEAN)
    seed: int = 0
    snapshot_threshold: int = 1000
    uuid_namespace: str = "6f1f1a3e-0000-4000-8000-000000000000"
    """Shared ``uuid5`` namespace for command ids.

    ``_Projection`` derives deterministic incident ids from the proposing
    command's uuid.  Production replicas are separate processes, where the
    process-global id seed cannot collide; in one process (tests, this harness)
    they share it.  The harness therefore gives every command a globally unique
    ``uuid5`` instead: ids stay deterministic per command and two replicas can
    never mint the same incident id.
    """


class ChaosCluster:
    """Five Raft replicas, a dirty network, and a scriptable sandbox."""

    def __init__(
        self,
        base_dir: Path | str,
        *,
        sandbox: FakeSandbox,
        trace: Trace,
        config: ClusterConfig | None = None,
        monkeypatch=None,
    ) -> None:
        self.config = config or ClusterConfig()
        self.base_dir = Path(base_dir)
        self.sandbox = sandbox
        self.trace = trace
        self._monkeypatch = monkeypatch
        self.network = NetworkModel(profile=self.config.network, seed=self.config.seed)
        self.replicas: dict[str, Replica] = {}
        self.authority_store: SQLiteStore | None = None
        self._stop = threading.Event()
        self._pump_thread: threading.Thread | None = None
        self._started = False
        self._previous_tools: dict[str, Any] = {}
        # Set by ``kill()`` so a scenario can hold the pipeline at a known
        # point (inside a tool hook) until the leader is actually stopped.
        self._kill_requested = False
        self._released = threading.Event()

    # -- construction ----------------------------------------------------
    def start(self) -> None:
        self.base_dir.mkdir(parents=True, exist_ok=True)
        # Shared fencing authority (the demo's external SQLite watermark).
        self.authority_store = SQLiteStore(self.base_dir / "fencing.sqlite3")
        self.authority_store.initialize()
        authority = SQLiteFencingAuthority(self.authority_store)

        for node_id in self.config.node_ids:
            peers = [peer for peer in self.config.node_ids if peer != node_id]
            store = RaftStore(
                node_id,
                peers,
                self.network,
                data_dir=self.base_dir / "raft" / node_id,
                snapshot_threshold=self.config.snapshot_threshold,
                election_timeout_range=self.config.election_timeout_range_s,
                heartbeat_interval_s=self.config.heartbeat_interval_s,
                tick_interval_s=self.config.tick_interval_s,
                leadership_command=_recovery_command,
            )
            _install_unique_command_ids(store, node_id, self.config.uuid_namespace)
            fence = RaftRemediationFence(node=store.node, authority=authority)
            store.node.add_leadership_listener(leadership_listener(fence))
            store.node.add_leadership_listener(self._leadership_tracer(node_id))
            orchestrator = build_orchestrator(
                store,
                docker_client=self.sandbox.docker_client(),
                health_client=self.sandbox.health_client(),
                health_url="http://nginx/health",
                leadership=RaftLeadershipGate(node=store.node),
                fence=fence,
            )
            self.replicas[node_id] = Replica(node_id, store, orchestrator)

        # The fake sandbox is the only target layer the harness fakes: every
        # other component (orchestrator, executor, allowlist dispatch) is real.
        self._previous_tools = self.sandbox.install_tools(allowlist, self._monkeypatch)

        self._started = True
        for replica in self.replicas.values():
            replica.node.start()
        self._pump_thread = threading.Thread(
            target=self._pump_loop, name="chaos-network", daemon=True
        )
        self._pump_thread.start()

    def _pump_loop(self) -> None:
        """Advance the network clock so delayed/lossy messages land."""
        while not self._stop.wait(0.001):
            self.network.pump(time.monotonic())

    def _leadership_tracer(self, node_id: str):
        def _listener(node, is_leader: bool, token) -> None:
            self.trace.record(
                "leader",
                node_id,
                is_leader=is_leader,
                term=node.current_term,
                generation=node.leadership_generation,
                log_index=node.last_log_index,
                token=None if token is None else (token.term, token.index),
            )

        return _listener

    # -- driving ---------------------------------------------------------
    def step(self, *, run_pipeline: bool = True) -> None:
        """Run one gated pipeline pass per live replica (as the worker loop does)."""
        for replica in list(self.replicas.values()):
            if not self._started or replica.node.state is RaftState.STOPPED:
                continue
            if not run_pipeline:
                continue
            self.sandbox.bind_replica(replica.node_id)
            self.sandbox.bind_epoch(replica.node_id, replica.node.leadership_generation)
            try:
                replica.run_pipeline_pass()
            except NotLeaderError:
                # Exactly what run_polling_loop does: losing the lease between
                # the gate check and the proposal aborts this pass.
                self.trace.record("pipeline_error", replica.node_id, reason="not_leader")
            except FencingError as exc:
                self.trace.record(
                    "pipeline_error",
                    replica.node_id,
                    reason=type(exc).__name__,
                    message=str(exc),
                )
            finally:
                self.sandbox.release_replica()

    def advance(self, seconds: float, *, run_pipeline: bool = True) -> None:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.step(run_pipeline=run_pipeline)
            time.sleep(0.005)

    def advance_until(
        self,
        predicate,
        *,
        timeout_s: float = 10.0,
        run_pipeline: bool = True,
        label: str = "",
    ) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            self.step(run_pipeline=run_pipeline)
            if predicate():
                return True
            time.sleep(0.005)
        if predicate():
            return True
        if label:
            self.trace.record("timeout", label)
        return False

    def wait_for_kill_request(self, timeout_s: float) -> bool:
        """Block until ``kill()`` runs; used by tool hooks inside a pipeline pass."""
        return self._released.wait(timeout_s)

    @property
    def kill_requested(self) -> bool:
        """True once a scenario asked for a kill (see ``ClusterConfig`` notes)."""
        return self._kill_requested

    # -- introspection ---------------------------------------------------
    def live_replicas(self) -> list[Replica]:
        return [r for r in self.replicas.values() if r.state is not RaftState.STOPPED]

    def leaders(self) -> list[Replica]:
        return [r for r in self.replicas.values() if r.node.is_leader()]

    def active_leader(self) -> Replica | None:
        leaders = self.leaders()
        if not leaders:
            return None
        if len(leaders) > 1:
            # A just-partitioned ex-leader keeps ``state=LEADER`` until its
            # lease expires.  Prefer the node the followers currently hear
            # from; fall back to the highest term, then commit index.
            heard = Counter(
                replica.node.leader_id
                for replica in self.replicas.values()
                if replica.node.state is RaftState.FOLLOWER and replica.node.leader_id
            )
            leaders.sort(
                key=lambda replica: (
                    heard.get(replica.node_id, 0),
                    replica.node.current_term,
                    replica.node.commit_index,
                )
            )
        return leaders[-1]

    def leader_id(self) -> str | None:
        leader = self.active_leader()
        return leader.node_id if leader else None

    def replica(self, node_id: str) -> Replica:
        return self.replicas[node_id]

    def positions(self) -> dict[str, dict[str, object]]:
        return {
            node_id: {
                "state": replica.state.value,
                "term": replica.node.current_term,
                "commit_index": replica.node.commit_index,
                "last_applied": replica.node.last_applied,
                "is_leader": replica.node.is_leader(),
            }
            for node_id, replica in self.replicas.items()
        }

    def convergence(self, *, live_only: bool = False) -> dict[str, Any]:
        replicas = self.live_replicas() if live_only else list(self.replicas.values())
        return convergence_report([replica.store for replica in replicas])

    # -- failure injection ----------------------------------------------
    def kill(self, node_id: str, *, reason: str = "crash") -> None:
        """Stop a replica permanently (its WAL stays on disk)."""
        replica = self.replicas[node_id]
        was_leader = replica.state is RaftState.LEADER
        replica.node.stop()
        # Record the kill before releasing any hook, so a plan held open at a
        # step is still unapplied in the timeline when the kill is stamped.
        self.trace.record("fault", node_id, fault="kill", reason=reason, was_leader=was_leader)
        self._kill_requested = True
        self._released.set()

    def restart(self, node_id: str) -> None:
        """Bring a stopped replica back with its own WAL."""
        replica = self.replicas[node_id]
        replica.node.start()
        self.trace.record("heal", node_id, fault="restart")

    def partition(self, minority: list[str], majority: list[str]) -> dict[str, str]:
        groups = self.network.split(minority, majority)
        self.trace.record(
            "fault",
            "network",
            fault="partition",
            minority=list(minority),
            majority=list(majority),
        )
        return groups

    def heal(self) -> None:
        self.network.heal()
        self.trace.record("heal", "network", fault="partition")

    def set_network(self, profile: NetworkProfile) -> None:
        self.network.set_profile(profile)
        self.trace.record(
            "fault",
            "network",
            fault="profile",
            profile=profile.name,
            delay_ms=profile.delay_ms,
            loss=profile.loss,
        )

    def clear_network(self) -> None:
        self.network.set_profile(CLEAN)
        self.trace.record("heal", "network", fault="profile", profile=CLEAN.name)

    # -- teardown --------------------------------------------------------
    def stop(self) -> None:
        self._started = False
        self._stop.set()
        for replica in self.replicas.values():
            try:
                replica.node.stop()
            except Exception:  # pragma: no cover - best effort
                pass
        thread, self._pump_thread = self._pump_thread, None
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
        if self._previous_tools and self._monkeypatch is None:
            allowlist.TOOL_REGISTRY = self._previous_tools


def to_json_command(kind: str, key: str, args: dict[str, Any]) -> bytes:
    """Serialise one deterministic command (mirrors ``RaftStore._write``)."""
    from pydantic_core import to_json

    return to_json(dict(id=key, kind=kind, timestamp=datetime.now(UTC).isoformat(), args=args))


def _install_unique_command_ids(store: RaftStore, node_id: str, namespace: str) -> None:
    """Give every replica a distinct command-id seed (see ``ClusterConfig``)."""
    namespace_uuid = uuid.UUID(namespace)

    def _write(kind, **args):
        key = str(uuid.uuid5(namespace_uuid, f"{node_id}/{uuid.uuid4()}"))
        payload = to_json_command(kind, key, args)
        with store._lock:
            store._pending[key] = None
        try:
            store.node.submit_committed(payload)
        finally:
            with store._lock:
                result = store._pending.pop(key)
        if isinstance(result, Exception):
            raise result
        if result is None:
            raise RuntimeError("command not applied")
        return result

    setattr(store, "_write", _write)


def _recovery_command() -> bytes:
    from agent.storage.raft_store import recovery_command

    return recovery_command()
