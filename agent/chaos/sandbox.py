"""Deterministic fake Docker sandbox for the in-process chaos suite.

The real sandbox has two labelled containers (``nginx`` and ``app``) whose
state the controller observes through the socket proxy.  This module models
exactly the fields the observer, detector and planner read, and nothing else:

* the **fault flags** come from a :class:`agent.chaos.injection.SimulatedFaults`
  (so a scenario's fault injection drives the observed container state);
* **restart counters** increment when a remediation tool restarts a container;
* **health** answers 503 while nginx has a broken config or the app is
  crash-looping, 200 otherwise;
* every ``restart_container`` call is timestamped in the shared
  :class:`agent.chaos.trace.Trace`, tagged with the replica that performed it.

Because the *only* way to repair the sandbox is through the allowlisted tools,
``FakeSandbox.install_tools`` is also how the harness detects duplicate
remediation: two restarts of nginx in one incident show up as two executions.
"""

from __future__ import annotations

import hashlib
import threading
from types import SimpleNamespace
from typing import Any

from agent.chaos.injection import SimulatedFaults
from agent.chaos.trace import Trace

NGINX_IMAGE = "nginx:1.27-alpine"
APP_IMAGE = "chaos/app:latest"


class FakeSandbox:
    """Mutable target cluster: ``nginx`` + ``app`` containers."""

    def __init__(self, faults: SimulatedFaults, trace: Trace) -> None:
        self.faults = faults
        self.trace = trace
        self._lock = threading.Lock()
        self.restart_counts = {"nginx": 0, "app": 0}
        # Container id -> role.  Ids are stable across observations.
        self._ids = {
            "nginx": hashlib.sha256(b"nginx").hexdigest()[:64],
            "app": hashlib.sha256(b"app").hexdigest()[:64],
        }
        # Node id that owns the currently running pipeline pass.
        self._owner = threading.local()
        # Node id -> leadership generation of that node's live pipeline.
        self._epochs: dict[str, int] = {}
        # Tool name -> callable(name, node_id), run after the call is recorded.
        # Scenarios use it to hold a plan at a deterministic point (e.g. to kill
        # the leader with the plan half-applied).
        self._tool_hooks: dict[str, Any] = {}
        self.restarts: list[tuple[str, str]] = []  # (role, node_id)

    # -- wiring ----------------------------------------------------------
    def bind_replica(self, node_id: str) -> None:
        """Associate the calling thread with a node id for the current pass."""
        self._owner.node_id = node_id

    def release_replica(self) -> None:
        self._owner.node_id = None

    def _current_node(self) -> str:
        # The harness binds the node id for the duration of one pipeline pass;
        # tool shims always run inside that pass.
        node_id = getattr(self._owner, "node_id", None)
        if node_id:
            return node_id
        return threading.current_thread().name.split("-")[-1]

    def set_tool_hook(self, tool: str, hook) -> None:
        """Run ``hook(tool, node_id)`` after ``tool`` executes (scenario only)."""
        self._tool_hooks[tool] = hook

    def clear_tool_hook(self, tool: str) -> None:
        self._tool_hooks.pop(tool, None)

    def bind_epoch(self, node_id: str, epoch: int) -> None:
        """Remember the leadership generation acting right now."""
        self._epochs[node_id] = epoch

    def _current_epoch(self, node_id: str) -> int | None:
        return self._epochs.get(node_id)

    def _call(self, name: str) -> str:
        """Run the scenario hook, then record the execution.

        Hooks run first so a scenario can block a plan *before* the held tool is
        recorded: the trace then shows the kill happening with the plan still
        open at that step, which is the claim ``leader_kill`` makes.
        """
        node_id = self._current_node()
        hook = self._tool_hooks.get(name)
        if hook is not None:
            hook(name, node_id)
        self.trace.record_execution(node_id, name, epoch=self._current_epoch(node_id))
        return node_id

    # -- observed state --------------------------------------------------
    @property
    def nginx_faulty(self) -> bool:
        return self.faults.nginx_config_broken

    @property
    def app_faulty(self) -> bool:
        return self.faults.app_crash_enabled

    @property
    def healthy(self) -> bool:
        return not self.nginx_faulty and not self.app_faulty

    def fault_injection_restart(self, role: str) -> None:
        """The controlled restart edge the shell fault scripts perform."""
        with self._lock:
            self.restart_counts[role] += 1

    def _container_state(self, role: str) -> dict[str, Any]:
        faulty = self.nginx_faulty if role == "nginx" else self.app_faulty
        if role == "nginx":
            if faulty:
                return {
                    "Status": "restarting",
                    "Running": False,
                    "Restarting": True,
                    "ExitCode": 1,
                    "Error": "",
                    "StartedAt": "2026-05-16T00:00:00Z",
                    "FinishedAt": "2026-05-16T00:00:01Z",
                }
            return {
                "Status": "running",
                "Running": True,
                "Restarting": False,
                "ExitCode": 0,
                "Error": "",
                "StartedAt": "2026-05-16T00:00:00Z",
                "FinishedAt": "0001-01-01T00:00:00Z",
            }
        # ``enable_app_crash.sh`` writes ``crash_on_start`` and restarts the app.
        # From Docker's restart policy's point of view the app is then in a
        # crash loop (restarting, growing RestartCount), so that is what the
        # detector sees and what the planner repairs.
        crash_looping = faulty
        if crash_looping:
            return {
                "Status": "restarting",
                "Running": False,
                "Restarting": True,
                "ExitCode": 1,
                "Error": "",
                "StartedAt": "2026-05-16T00:00:00Z",
                "FinishedAt": "2026-05-16T00:00:01Z",
            }
        return {
            "Status": "running",
            "Running": True,
            "Restarting": False,
            "ExitCode": 0,
            "Error": "",
            "StartedAt": "2026-05-16T00:00:00Z",
            "FinishedAt": "0001-01-01T00:00:00Z",
        }

    def inspect(self, role: str) -> dict[str, Any]:
        if role == "app" and self.app_faulty:
            # Docker's restart policy keeps a crash-on-start container in a
            # restart loop, so the observer sees the counter climb past the
            # detector's threshold after a few polls.
            with self._lock:
                if self.restart_counts["app"] < 3:
                    self.restart_counts["app"] += 1
        return {
            "Name": f"/chaos-{role}-1",
            "RestartCount": self.restart_counts[role],
            "Config": {
                "Image": NGINX_IMAGE if role == "nginx" else APP_IMAGE,
                "Labels": {"sre.demo": "true", "sre.demo.role": role},
            },
            "State": self._container_state(role),
        }

    def logs(self, role: str) -> str:
        if role == "nginx" and self.nginx_faulty:
            return (
                'nginx: [emerg] unknown directive "definitely_invalid_directive" in '
                "/etc/nginx/conf.d/site.conf:3"
            )
        if role == "app" and self.app_faulty:
            return "Traceback (most recent call last):\nRuntimeError: crash_on_start=True"
        return 'nginx: configuration file /etc/nginx/nginx.conf test is successful'

    def health_status(self) -> int:
        return 200 if self.healthy else 503

    def restart(self, role: str, node_id: str) -> None:
        """Apply a restart, timestamped, tagged with the replica that did it.

        This tool records its own execution (it needs the container role), so it
        invokes the scenario hook here instead of going through ``_call``. The
        execution is stamped **before** the hook runs: a hook that kills the
        leader must not make the restart look like it happened after the kill.
        """
        epoch = self._current_epoch(node_id)
        with self._lock:
            self.restart_counts[role] += 1
            self.restarts.append((role, node_id))
        self.trace.record_execution(node_id, f"restart_container:{role}", epoch=epoch)
        hook = self._tool_hooks.get("restart_container")
        if hook is not None:
            hook("restart_container", node_id)

    # -- client shims ----------------------------------------------------
    def docker_client(self) -> "FakeDockerClient":
        return FakeDockerClient(self)

    def health_client(self) -> "FakeHealthClient":
        return FakeHealthClient(self)

    # -- remediation tools ----------------------------------------------
    def install_tools(self, allowlist_module, monkeypatch=None) -> dict[str, Any]:
        """Replace the tool registry with sandbox-backed fakes.

        Each tool records the call in the trace under the *calling replica* so
        the harness can attribute executions without parsing logs.  With a
        ``pytest`` monkeypatch the change is reverted automatically; without
        one the previous registry is returned so the caller can restore it.
        """
        sandbox = self

        def trace_tool(name: str):
            def _tool(**kwargs: Any) -> dict[str, Any]:
                node = sandbox._call(name)
                return {"tool": name, "node": node, **kwargs}

            return _tool

        def render_known_good_nginx_config(**_: Any) -> dict[str, Any]:
            return {"rendered": True, "node": sandbox._call("render_known_good_nginx_config")}

        def nginx_configtest(**_: Any) -> dict[str, Any]:
            return {"passed": True, "node": sandbox._call("nginx_configtest")}

        def atomic_replace(**_: Any) -> dict[str, Any]:
            node = sandbox._call("atomic_replace")
            sandbox.faults.nginx_config_broken = False
            return {"replaced": True, "node": node}

        def restart_container(name: str = "nginx", **_: Any) -> dict[str, Any]:
            node = sandbox._current_node()
            sandbox.restart(name, node)
            return {"restarted": name, "node": node}

        def write_runtime_flags(flags: dict[str, Any] | None = None, **_: Any) -> dict[str, Any]:
            node = sandbox._call("write_runtime_flags")
            if flags is not None and flags.get("crash_on_start") is False:
                sandbox.faults.app_crash_enabled = False
            return {"written": True, "node": node}

        def verify_health_stable(**_: Any) -> dict[str, Any]:
            node = sandbox._call("verify_health_stable")
            return {"stable": sandbox.healthy, "node": node}

        registry = {
            "render_known_good_nginx_config": render_known_good_nginx_config,
            "nginx_configtest": nginx_configtest,
            "atomic_replace": atomic_replace,
            "restart_container": restart_container,
            "write_runtime_flags": write_runtime_flags,
            "verify_health_stable": verify_health_stable,
            "noop": trace_tool("noop"),
        }
        previous = dict(getattr(allowlist_module, "TOOL_REGISTRY", {}))
        if monkeypatch is not None:
            monkeypatch.setattr(allowlist_module, "TOOL_REGISTRY", registry)
        else:
            allowlist_module.TOOL_REGISTRY = registry
        return previous


class FakeDockerClient:
    """The slice of ``DockerClient`` the observer uses."""

    def __init__(self, sandbox: FakeSandbox) -> None:
        self.sandbox = sandbox

    def list_labeled_containers(self, label: Any = "sre.demo=true") -> list[dict[str, Any]]:
        return [{"Id": self.sandbox._ids["nginx"]}, {"Id": self.sandbox._ids["app"]}]

    def inspect_container(self, container_id: str) -> dict[str, Any]:
        for role, identifier in self.sandbox._ids.items():
            if identifier == container_id:
                return self.sandbox.inspect(role)
        raise KeyError(container_id)

    def container_logs(self, container_id: str, tail: int = 100) -> str:
        for role, identifier in self.sandbox._ids.items():
            if identifier == container_id:
                return self.sandbox.logs(role)
        raise KeyError(container_id)


class FakeHealthClient:
    """The slice of ``HealthClient`` the observer uses."""

    def __init__(self, sandbox: FakeSandbox) -> None:
        self.sandbox = sandbox

    def get(self, url: str, timeout_s: float = 2.0) -> Any:
        status = self.sandbox.health_status()
        return SimpleNamespace(ok=status == 200, status_code=status, body="ok", error=None)
