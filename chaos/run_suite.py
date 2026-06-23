#!/usr/bin/env python3
"""Chaos suite entry point.

Two modes:

``--mode in-process`` (default)
    Five real Raft replicas in one process, each with a real WAL and the real
    remediation orchestrator, talking over a scriptable network that can
    partition, delay and drop.  Deterministic, no Docker required.

``--mode docker``
    The live five-node Compose deployment: real ``docker network disconnect``
    partitions, ``tc netem`` loss inside the agents' network namespace, real
    container restarts via the socket proxy, and convergence read back from
    every replica's HTTP API.

Both modes write ``docs/chaos-report.md`` (and optionally raw JSON).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from agent.chaos.report import write_report  # noqa: E402
from agent.chaos.scenarios import SCENARIOS, run_scenario  # noqa: E402


def _parse_names(raw: str | None) -> list[str] | None:
    if not raw:
        return None
    names = [chunk.strip() for chunk in raw.split(",") if chunk.strip()]
    unknown = [name for name in names if name not in SCENARIOS]
    if unknown:
        raise SystemExit(
            f"unknown scenario(s): {', '.join(unknown)}\nknown: {', '.join(sorted(SCENARIOS))}"
        )
    return names


def run_in_process(args: argparse.Namespace) -> list:
    from agent.chaos import scenarios as scenario_module

    results = []
    names = _parse_names(args.scenarios) or list(SCENARIOS)
    workdir = Path(args.workdir or Path(args.json or "docs").parent / ".chaos-work")
    if not workdir.is_absolute():
        workdir = REPO_ROOT / workdir
    for name in names:
        print(f"[chaos] running {name} …", flush=True)
        result = run_scenario(name, workdir / name, entries=args.bench_entries)
        status = "PASS" if result.passed else "FAIL"
        print(f"[chaos] {name}: {status} ({result.duration_s:.2f}s)", flush=True)
        for invariant in result.invariants:
            if not invariant.passed:
                print(f"        ✗ {invariant.name}: {invariant.detail}", flush=True)
        results.append(result)
    del scenario_module
    return results


def run_docker(args: argparse.Namespace) -> list:
    from agent.chaos.docker_runner import run_docker_suite

    names = _parse_names(args.scenarios) or None
    return run_docker_suite(names, project_dir=args.project, keep_up=args.keep_up)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--mode",
        choices=("in-process", "docker"),
        default="in-process",
        help="harness backend (default: in-process)",
    )
    parser.add_argument(
        "--scenarios",
        help=f"comma-separated subset; default is every scenario ({', '.join(SCENARIOS)})",
    )
    parser.add_argument(
        "--report",
        default=str(REPO_ROOT / "docs" / "chaos-report.md"),
        help="Markdown report path",
    )
    parser.add_argument("--json", help="also write raw results JSON here")
    parser.add_argument(
        "--workdir", help="scratch directory for replica WALs (default: docs/.chaos-work)"
    )
    parser.add_argument("--bench-entries", type=int, default=1000)
    parser.add_argument("--project", default=str(REPO_ROOT), help="repo root for docker mode")
    parser.add_argument(
        "--keep-up",
        action="store_true",
        help="docker mode: leave the stack running afterwards",
    )
    parser.add_argument(
        "--fail-on-invariant",
        action="store_true",
        help="exit non-zero when any invariant fails (recommended in CI)",
    )
    args = parser.parse_args(argv)

    results = run_docker(args) if args.mode == "docker" else run_in_process(args)

    command = "python chaos/run_suite.py " + " ".join(
        part for part in (argv if argv is not None else sys.argv[1:]) if part
    )
    path = write_report(
        args.report,
        results,
        mode=f"{args.mode} ({'Docker Compose, 5 replicas' if args.mode == 'docker' else '5 in-process replicas'})",
        command=command.strip(),
    )
    print(f"[chaos] report written to {path}")

    if args.json:
        payload = {
            "mode": args.mode,
            "passed": all(result.passed for result in results),
            "scenarios": [result.as_dict() for result in results],
        }
        json_path = Path(args.json)
        if not json_path.is_absolute():
            json_path = REPO_ROOT / json_path
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
        print(f"[chaos] raw results written to {json_path}")

    failed = [result.name for result in results if not result.passed]
    if failed:
        print(f"[chaos] FAILED: {', '.join(failed)}")
        return 1 if args.fail_on_invariant else 0
    print("[chaos] all invariants held")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
