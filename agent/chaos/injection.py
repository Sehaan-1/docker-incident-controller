"""Fault injection into the target sandbox (the automated ``fault_injection/``).

Two backends implement the same tiny protocol:

``SandboxFaults``
    Inside the agent container (or with ``docker compose exec`` from the host):
    rewrites the shared ``nginx_conf`` volume and the ``runtime`` flags volume
    exactly like ``fault_injection/break_nginx_config.sh`` and
    ``fault_injection/enable_app_crash.sh``, then restarts the target.

``SimulatedFaults``
    A pure in-memory twin used by the in-process chaos suite.  It flips the
    same logical flags, so the *scenario* code is identical in both modes and
    the invariants are tested by the same assertions.

The ``chaos`` package never bypasses the controller's allowlist: it only
touches the two files those scripts touch, from the same mounted volume.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Protocol, runtime_checkable

BROKEN_NGINX_CONFIG = "server {\n    listen 80;\n    definitely_invalid_directive on;\n}\n"


@runtime_checkable
class FaultInjector(Protocol):
    """What a chaos scenario may do to the sandbox."""

    def break_nginx_config(self) -> dict[str, object]:
        """Install an nginx configuration that fails ``nginx -t``."""

    def enable_app_crash(self) -> dict[str, object]:
        """Set ``crash_on_start`` so the app crash-loops."""

    def clear_nginx_config(self) -> dict[str, object]:
        """Restore the known-good nginx snippet (start of a scenario)."""

    def clear_app_crash(self) -> dict[str, object]:
        """Clear ``crash_on_start`` (start of a scenario)."""


class SimulatedFaults:
    """In-memory sandbox faults for the in-process chaos suite."""

    def __init__(self) -> None:
        self.nginx_config_broken = False
        self.app_crash_enabled = False
        self.history: list[dict[str, object]] = []

    def _note(self, action: str, **detail: object) -> dict[str, object]:
        record = {"action": action, **detail}
        self.history.append(record)
        return record

    def break_nginx_config(self) -> dict[str, object]:
        self.nginx_config_broken = True
        return self._note("break_nginx_config", broken=self.nginx_config_broken)

    def enable_app_crash(self) -> dict[str, object]:
        self.app_crash_enabled = True
        return self._note("enable_app_crash", crash_on_start=self.app_crash_enabled)

    def clear_nginx_config(self) -> dict[str, object]:
        self.nginx_config_broken = False
        return self._note("clear_nginx_config", broken=False)

    def clear_app_crash(self) -> dict[str, object]:
        self.app_crash_enabled = False
        return self._note("clear_app_crash", crash_on_start=False)


class SandboxFaults:
    """Real file-level injection using the same volumes as the shell scripts.

    ``known_good_config`` is the pristine snippet (``services/nginx/site.conf``
    inside the image).  ``restart`` is called with a container name after a
    mutation; the default is a no-op so the class is usable from a unit test.
    """

    def __init__(
        self,
        nginx_conf_dir: str | Path = "/nginx_conf",
        runtime_dir: str | Path = "/runtime",
        known_good_config: str | Path = "/workspace/services/nginx/site.conf",
        *,
        restart=None,
    ) -> None:
        self.nginx_conf_dir = Path(nginx_conf_dir)
        self.runtime_dir = Path(runtime_dir)
        self.known_good_config = Path(known_good_config)
        self._restart = restart
        self.history: list[dict[str, object]] = []

    def _note(self, action: str, **detail: object) -> dict[str, object]:
        record = {"action": action, **detail}
        self.history.append(record)
        return record

    def _restart_container(self, name: str) -> None:
        if self._restart is None:
            return
        try:
            self._restart(name)
        except Exception as exc:  # a non-zero restart is an expected fault edge
            self.history.append({"action": "restart_failed", "container": name, "error": str(exc)})

    def break_nginx_config(self) -> dict[str, object]:
        target = self.nginx_conf_dir / "site.conf"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(BROKEN_NGINX_CONFIG, encoding="utf-8")
        self._restart_container("nginx")
        return self._note("break_nginx_config", path=str(target))

    def enable_app_crash(self) -> dict[str, object]:
        target = self.runtime_dir / "flags.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps({"crash_on_start": True}) + "\n", encoding="utf-8")
        self._restart_container("app")
        return self._note("enable_app_crash", path=str(target))

    def clear_nginx_config(self) -> dict[str, object]:
        target = self.nginx_conf_dir / "site.conf"
        target.parent.mkdir(parents=True, exist_ok=True)
        if self.known_good_config.exists():
            shutil.copyfile(self.known_good_config, target)
        return self._note("clear_nginx_config", path=str(target))

    def clear_app_crash(self) -> dict[str, object]:
        target = self.runtime_dir / "flags.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps({"crash_on_start": False}) + "\n", encoding="utf-8")
        return self._note("clear_app_crash", path=str(target))
