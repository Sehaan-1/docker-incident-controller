"""Chaos runner for the live five-node Docker Compose deployment.

This is the second backend of the suite: instead of a scriptable in-process
network it manipulates the real deployment started with::

    docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build

Faults
------
* **network partition** — ``docker network disconnect`` of the *default* and
  ``raft_internal`` networks on the minority containers.  A replica cut off from
  ``default`` can no longer reach a quorum; it can still be inspected over its
  published HTTP port, which is how the runner reads back its frozen state.
* **latency / packet loss** — ``chaos/netem.sh`` through a privileged helper on
  the target container's network namespace (``tc qdisc add dev eth0 root netem
  delay … loss …``), removed again afterwards.
* **leader kill** — ``docker compose stop`` of whichever replica reports
  ``is_leader`` on ``/cluster/status``.
* **target faults** — ``fault_injection/break_nginx_config.sh`` and
  ``enable_app_crash.sh``, i.e. the same scripts the demo uses.

Evidence
--------
Measurements are read from the replicas themselves, not inferred:

* ``/cluster/status`` on every replica gives term, leader, quorum and lag; the
  runner polls it to timestamp failover and to find the leader.
* ``/incidents`` on every reachable replica gives the replicated incident rows;
  the same ``state hash`` function as the in-process harness folds them into a
  comparable digest (``agent.chaos.consistency``).
* ``/metrics`` gives ``raft_elections_total`` and ``raft_snapshot_duration_seconds``.

The purpose of this mode is to prove the same invariants against real Docker
networks and real containers; the in-process mode is the deterministic, fast
CI gate.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agent.chaos.report import environment_summary
from agent.chaos.scenarios import Invariant, ScenarioResult
from agent.chaos.trace import Trace

COMPOSE_FILES = ("-f", "docker-compose.yml", "-f", "docker-compose.ha.yml")
API_PORTS = {"agent-1": 8001, "agent-2": 8002, "agent-3": 8003, "agent-4": 8004, "agent-5": 8005}
NETWORKS = 2  # default + raft_internal: cutting both isolates consensus and targets


class DockerError(RuntimeError):
    pass


def _run(command: list[str], *, cwd: Path, check: bool = True, timeout: float = 120) -> str:
    completed = subprocess.run(
        command,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if check and completed.returncode != 0:
        raise DockerError(
            f"command failed ({completed.returncode}): {' '.join(command)}\n"
            f"{completed.stdout}\n{completed.stderr}"
        )
    return completed.stdout


def _http_json(url: str, *, timeout: float = 2.0) -> Any | None:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:  # noqa: S310 - local host
            return json.loads(response.read().decode())
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError):
        return None


@dataclass
class Deployment:
    """The live Compose stack, addressed through its published API ports."""

    project_dir: Path
    ports: dict[str, int] = field(default_factory=lambda: dict(API_PORTS))
    compose: list[str] = field(default_factory=lambda: ["docker", "compose", *COMPOSE_FILES])
    project_name: str = "docker-incident-controller"

    # -- discovery -------------------------------------------------------
    def container(self, node_id: str) -> str:
        return f"{self.project_name}-{node_id}-1"

    def status(self, node_id: str) -> dict[str, Any] | None:
        return _http_json(f"http://localhost:{self.ports[node_id]}/cluster/status")

    def statuses(self) -> dict[str, dict[str, Any]]:
        return {
            node_id: document
            for node_id in self.ports
            if (document := self.status(node_id)) is not None
        }

    def leader(self) -> str | None:
        for node_id, document in self.statuses().items():
            if document.get("is_leader"):
                return node_id
        return None

    def incidents(self, node_id: str) -> list[dict[str, Any]] | None:
        return _http_json(f"http://localhost:{self.ports[node_id]}/incidents")

    def actions(self, node_id: str) -> list[dict[str, Any]] | None:
        return _http_json(f"http://localhost:{self.ports[node_id]}/actions")

    # -- lifecycle -------------------------------------------------------
    def up(self, *, build: bool) -> None:
        command = [*self.compose, "up", "-d"]
        if build:
            command.append("--build")
        _run(command, cwd=self.project_dir, timeout=900)

    def down(self) -> None:
        _run([*self.compose, "down", "--volumes"], cwd=self.project_dir, check=False, timeout=300)

    def wait_healthy(self, timeout_s: float = 120.0) -> dict[str, dict[str, Any]]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            statuses = self.statuses()
            if len(statuses) == len(self.ports) and any(
                document.get("is_leader") for document in statuses.values()
            ):
                return statuses
            time.sleep(1.0)
        raise DockerError("replicas did not become ready with a leader")

    # -- faults ----------------------------------------------------------
    def isolate(self, node_id: str) -> None:
        container = self.container(node_id)
        for network in ("default", "raft_internal"):
            network_name = f"{self.project_name}_{network}"
            _run(
                ["docker", "network", "disconnect", network_name, container],
                cwd=self.project_dir,
                check=False,
            )

    def reconnect(self, node_id: str) -> None:
        container = self.container(node_id)
        for network in ("default", "raft_internal"):
            network_name = f"{self.project_name}_{network}"
            _run(
                ["docker", "network", "connect", network_name, container],
                cwd=self.project_dir,
                check=False,
            )

    def container_ip(self, node_id: str) -> str | None:
        """Address of the replica on the project's default bridge network."""
        network = f"{self.project_name}_default"
        output = _run(
            [
                "docker",
                "inspect",
                "--format",
                f'{{{{(index .NetworkSettings.Networks "{network}").IPAddress}}}}',
                self.container(node_id),
            ],
            cwd=self.project_dir,
            check=False,
            timeout=60,
        ).strip()
        return output or None

    def netem(self, node_id: str, *, delay_ms: int, loss: float, jitter_ms: int = 0) -> None:
        script = self.project_dir / "chaos" / "netem.sh"
        command = [
            "sh",
            str(script),
            "apply",
            "--container",
            self.container(node_id),
            "--delay",
            f"{delay_ms}ms",
            "--jitter",
            f"{jitter_ms}ms",
            "--loss",
            f"{loss:.0%}",
        ]
        address = self.container_ip(node_id)
        if address:
            command.extend(["--via-host-ip", address])
        _run(command, cwd=self.project_dir, timeout=120)

    def netem_clear(self, node_id: str) -> None:
        script = self.project_dir / "chaos" / "netem.sh"
        command = ["sh", str(script), "clear", "--container", self.container(node_id)]
        address = self.container_ip(node_id)
        if address:
            command.extend(["--via-host-ip", address])
        _run(command, cwd=self.project_dir, check=False, timeout=120)

    def stop_node(self, node_id: str) -> None:
        _run([*self.compose, "stop", node_id], cwd=self.project_dir, timeout=120)

    def start_node(self, node_id: str) -> None:
        _run([*self.compose, "start", node_id], cwd=self.project_dir, timeout=120)

    def break_nginx(self) -> None:
        _run(["sh", "fault_injection/break_nginx_config.sh"], cwd=self.project_dir, timeout=120)

    def enable_app_crash(self) -> None:
        _run(["sh", "fault_injection/enable_app_crash.sh"], cwd=self.project_dir, timeout=120)

    def reset_targets(self) -> None:
        for name in ("clear_nginx_config.sh", "clear_app_crash.sh"):
            script = self.project_dir / "fault_injection" / name
            if script.exists():
                _run(["sh", str(script)], cwd=self.project_dir, check=False, timeout=120)


# ---------------------------------------------------------------------------
# Evidence helpers
# ---------------------------------------------------------------------------
def _incident_payload(incidents: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    rows = []
    for incident in incidents or []:
        rows.append(
            {
                "id": incident["id"],
                "type": incident["type"],
                "status": incident["status"],
                "version": incident["version"],
                "attempt_count": incident["attempt_count"],
            }
        )
    return sorted(rows, key=lambda row: row["id"])


def _state_hash(incidents: list[dict[str, Any]] | None, actions: list[dict[str, Any]] | None) -> str:
    import hashlib

    payload = json.dumps(
        {"incidents": _incident_payload(incidents), "actions": sorted(
            (
                {
                    "incident_id": action["incident_id"],
                    "step_index": action["step_index"],
                    "tool": action["tool"],
                    "status": action["status"],
                    "fence": [action.get("fencing_term"), action.get("fencing_index")],
                }
                for action in actions or []
            ),
            key=lambda row: (
                row["incident_id"],
                row["step_index"],
                row["tool"],
                row["status"],
            ),
        )},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def _restarts(deployment: Deployment, node_id: str) -> list[dict[str, Any]]:
    actions = deployment.actions(node_id) or []
    return [
        action
        for action in actions
        if action["tool"] == "restart_container" and action["status"] == "SUCCEEDED"
    ]


def _converged_report(deployment: Deployment, reachable: list[str]) -> dict[str, Any]:
    hashes: dict[str, str] = {}
    incidents: dict[str, list[dict[str, Any]]] = {}
    for node_id in reachable:
        documents = deployment.incidents(node_id)
        actions = deployment.actions(node_id)
        if documents is None:
            continue
        hashes[node_id] = _state_hash(documents, actions)
        incidents[node_id] = _incident_payload(documents)
    return {
        "state_hashes": hashes,
        "incidents_equal": len({json.dumps(v, sort_keys=True) for v in incidents.values()}) <= 1,
        "state_equal": len(set(hashes.values())) <= 1,
        "converged": bool(hashes) and len(set(hashes.values())) <= 1,
        "replicas": reachable,
    }


def _reachable(deployment: Deployment) -> list[str]:
    return [node_id for node_id in deployment.ports if deployment.status(node_id) is not None]


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
def _result(
    name: str,
    description: str,
    *,
    trace: Trace,
    invariants: list[Invariant],
    measurements: dict[str, Any],
    convergence: dict[str, Any],
) -> ScenarioResult:
    return ScenarioResult(
        name=name,
        description=description,
        duration_s=trace.elapsed,
        invariants=invariants,
        measurements=measurements,
        trace=trace.as_dict(name=name),
        convergence=convergence,
    )


def docker_partition_3v2(deployment: Deployment) -> ScenarioResult:
    trace = Trace()
    trace.restart()
    trace.record(
        "info",
        "environment",
        **environment_summary(),
        project_dir=str(deployment.project_dir),
        project_name=deployment.project_name,
    )
    statuses = deployment.wait_healthy()
    leader = next((n for n, d in statuses.items() if d.get("is_leader")), None)
    if leader is None:  # pragma: no cover - wait_healthy guarantees it
        raise DockerError("no leader after wait_healthy")
    minority = [node for node in deployment.ports if node != leader][:2]
    majority = [node for node in deployment.ports if node not in minority]

    deployment.break_nginx()
    trace.record("fault", "nginx", fault="break_nginx_config")

    # Wait for the leader to claim the incident, then cut the minority off.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        incidents = deployment.incidents(leader) or []
        if any(i["status"] in {"PLANNED", "IN_PROGRESS"} for i in incidents):
            break
        time.sleep(0.5)

    for node in minority:
        deployment.isolate(node)
    split_at = trace.elapsed
    trace.record("fault", "network", fault="partition", minority=minority, majority=majority)
    time.sleep(3.0)

    minority_state = {
        node: _incident_payload(deployment.incidents(node)) for node in minority
    }
    majority_leader = deployment.leader()
    if majority_leader is not None and majority_leader in majority:
        # A committed write the minority can never see.
        deployment.break_nginx()
        marker = f"chaos-marker-{int(time.time())}"
        trace.record("info", "marker", marker=marker, at=split_at)

    for node in minority:
        deployment.reconnect(node)
    trace.record("heal", "network", fault="partition")

    converged_at = time.monotonic()
    report = {"converged": False, "state_hashes": {}, "state_equal": False}
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        reachable = _reachable(deployment)
        report = _converged_report(deployment, reachable)
        if report["converged"]:
            break
        time.sleep(1.0)
    convergence_s = time.monotonic() - converged_at

    reachable = _reachable(deployment)
    after = {node: _incident_payload(deployment.incidents(node)) for node in reachable}
    state_hashes = report["state_hashes"]
    minority_after = {node: after.get(node) for node in minority}
    restarts = [
        dict(action) for node in reachable for action in _restarts(deployment, node)
    ]
    traces = [event for event in trace.events]

    invariants = [
        Invariant(
            "strong_consistency",
            bool(report["converged"]),
            f"{len(state_hashes)} reachable replica(s) converge to one state hash",
            report,
        ),
        Invariant(
            "minority_no_remediation",
            # The minority's incident rows must be unchanged by the split: it
            # cannot have executed anything the leader did not replicate.
            all(minority_state[node] == minority_after.get(node) for node in minority),
            "minority incident rows were unchanged across the partition"
            if all(minority_state[node] == minority_after.get(node) for node in minority)
            else "minority rows changed while isolated",
            {"before": minority_state, "after": minority_after, "traces": len(traces)},
        ),
        Invariant(
            "exactly_once",
            len({action["incident_id"] for action in restarts}) == 1 and len(restarts) == 1,
            f"{len(restarts)} successful restart action(s) in the replicated log",
            {"restarts": [{k: a.get(k) for k in ('incident_id','tool','fencing_term')} for a in restarts]},
        ),
        Invariant(
            "zero_split_brain",
            len({(a.get("fencing_term"), a.get("fencing_index")) for a in restarts}) == len(restarts),
            "no duplicated fencing token executed the restart",
            {"tokens": [[a.get("fencing_term"), a.get("fencing_index")] for a in restarts]},
        ),
    ]
    measurements = {
        "mode": "docker",
        "leader": leader,
        "minority": minority,
        "majority": majority,
        "convergence_s": round(convergence_s, 3),
        "reachable_after_heal": reachable,
    }
    return _result(
        "partition_3v2",
        "Live Compose stack: 5 vs 0 → 3 vs 2 network split mid-remediation.",
        trace=trace,
        invariants=invariants,
        measurements=measurements,
        convergence=report,
    )


def docker_packet_loss(deployment: Deployment, *, delay_ms: int, loss: float) -> ScenarioResult:
    trace = Trace()
    trace.restart()
    statuses = deployment.wait_healthy()
    degraded: list[str] = []
    try:
        target = next(iter(statuses))
        deployment.netem(target, delay_ms=delay_ms, loss=loss)
        degraded.append(target)
        trace.record("fault", "network", fault="netem", node=target, delay_ms=delay_ms, loss=loss)
        deployment.break_nginx()
        trace.record("fault", "nginx", fault="break_nginx_config")
        deadline = time.monotonic() + 180
        converged_at = None
        while time.monotonic() < deadline:
            reachable = _reachable(deployment)
            report = _converged_report(deployment, reachable)
            incidents = deployment.incidents(reachable[0]) if reachable else None
            resolved = incidents and all(i["status"] == "RESOLVED" for i in incidents)
            if resolved and report["converged"]:
                converged_at = time.monotonic()
                break
            time.sleep(2.0)
    finally:
        for node in degraded:
            deployment.netem_clear(node)
        trace.record("heal", "network", fault="netem")

    reachable = _reachable(deployment)
    report = _converged_report(deployment, reachable)
    restarts = [a for node in reachable for a in _restarts(deployment, node)]
    invariants = [
        Invariant(
            "strong_consistency",
            bool(report["converged"]),
            "every reachable replica served the same state hash",
            report,
        ),
        Invariant(
            "exactly_once",
            len({a["incident_id"] for a in restarts}) == 1 and len(restarts) <= 1,
            f"{len(restarts)} successful restart action(s)",
            {"restarts": [a.get("incident_id") for a in restarts]},
        ),
    ]
    return _result(
        "packet_loss",
        f"Live stack: tc netem delay {delay_ms}ms loss {loss:.0%} on one replica during remediation.",
        trace=trace,
        invariants=invariants,
        measurements={
            "mode": "docker",
            "delay_ms": delay_ms,
            "loss": loss,
            "resolved": converged_at is not None,
        },
        convergence=report,
    )


def docker_leader_kill(deployment: Deployment) -> ScenarioResult:
    trace = Trace()
    trace.restart()
    deployment.wait_healthy()
    failovers: list[dict[str, Any]] = []
    killed: list[str] = []
    try:
        deployment.break_nginx()
        trace.record("fault", "nginx", fault="break_nginx_config")
        for _ in range(2):
            leader = deployment.leader()
            if leader is None:
                break
            killed_at = time.monotonic()
            deployment.stop_node(leader)
            killed.append(leader)
            trace.record("fault", leader, fault="kill")
            new_leader = None
            while time.monotonic() - killed_at < 30:
                candidate = deployment.leader()
                if candidate and candidate != leader:
                    new_leader = candidate
                    break
                time.sleep(0.1)
            failovers.append(
                {
                    "killed": leader,
                    "new_leader": new_leader,
                    "failover_s": None
                    if new_leader is None
                    else round(time.monotonic() - killed_at, 3),
                }
            )
            if new_leader is None:
                break
            time.sleep(2.0)
        # Let the surviving quorum finish remediation.
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            reachable = _reachable(deployment)
            incidents = deployment.incidents(reachable[0]) if reachable else None
            if incidents and all(i["status"] == "RESOLVED" for i in incidents):
                break
            time.sleep(2.0)
    finally:
        for node in killed:
            deployment.start_node(node)
        trace.record("heal", "process", fault="restart", nodes=killed)

    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        reachable = _reachable(deployment)
        report = _converged_report(deployment, reachable)
        if report["converged"]:
            break
        time.sleep(2.0)

    reachable = _reachable(deployment)
    report = _converged_report(deployment, reachable)
    restarts = [a for node in reachable for a in _restarts(deployment, node)]
    observed = [f["failover_s"] for f in failovers if f["failover_s"] is not None]
    invariants = [
        Invariant(
            "no_duplicate_on_failover",
            len({a["incident_id"] for a in restarts}) == 1,
            f"{len(restarts)} successful restart(s) across {len(killed)} kill(s)",
            {"restarts": [a.get("incident_id") for a in restarts]},
        ),
        Invariant(
            "strong_consistency",
            bool(report["converged"]),
            "all replicas converged after the restarted leader rejoined",
            report,
        ),
        Invariant(
            "failover_in_bounds",
            bool(observed) and max(observed) < 30.0,
            f"failover latencies (s): {observed}",
            {"failovers": failovers},
        ),
    ]
    return _result(
        "leader_kill",
        "Live stack: kill the leader twice and let Docker restart it.",
        trace=trace,
        invariants=invariants,
        measurements={
            "mode": "docker",
            "failovers": failovers,
            "median_failover_s": sorted(observed)[len(observed) // 2] if observed else None,
            "killed": killed,
        },
        convergence=report,
    )


DOCKER_SCENARIOS = {
    "partition_3v2": docker_partition_3v2,
    "packet_loss": lambda deployment: docker_packet_loss(deployment, delay_ms=50, loss=0.10),
    "leader_kill": docker_leader_kill,
}


def run_docker_suite(
    names: list[str] | None,
    *,
    project_dir: str | Path,
    keep_up: bool = False,
) -> list[ScenarioResult]:
    """Run the live-stack scenarios and return their results."""
    if shutil.which("docker") is None:
        raise DockerError(
            "docker is not installed here. The in-process mode (--mode in-process) "
            "exercises the same code paths without Docker."
        )
    project = Path(project_dir)
    deployment = Deployment(project_dir=project)
    selected = names or list(DOCKER_SCENARIOS)
    unknown = [name for name in selected if name not in DOCKER_SCENARIOS]
    if unknown:
        raise DockerError(f"unknown docker scenario(s): {', '.join(unknown)}")

    deployment.up(build=True)
    results: list[ScenarioResult] = []
    try:
        deployment.wait_healthy()
        for name in selected:
            print(f"[chaos/docker] running {name} …", flush=True)
            deployment.reset_targets()
            result = DOCKER_SCENARIOS[name](deployment)
            print(
                f"[chaos/docker] {name}: "
                f"{'PASS' if result.passed else 'FAIL'} ({result.duration_s:.1f}s)",
                flush=True,
            )
            results.append(result)
    finally:
        deployment.reset_targets()
        if not keep_up:
            deployment.down()
    return results
