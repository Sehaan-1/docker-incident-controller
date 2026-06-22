"""Chaos harness for the Raft-replicated incident controller.

This package is the automated version of ``fault_injection/``.  It has two
layers:

``agent.chaos.*`` (this package)
    The harness itself: a scriptable network model (partitions, latency,
    packet loss), fault injection into the target sandbox (nginx config /
    app crash flags) and a set of scenarios that drive a real Raft cluster and
    assert the safety/consistency invariants.

``chaos/`` (repository root)
    The entry points: ``chaos/run_suite.py`` for the Docker deployment and
    ``chaos/netem.sh`` / ``chaos/partition.sh`` for host-level ``tc``/``iptables``
    faults, plus ``docs/chaos-report.md`` with the recorded results.

See ``docs/chaos-report.md`` for the invariants that are proven and how to
reproduce every number in the report.
"""

from agent.chaos.network import NetworkModel, NetworkProfile
from agent.chaos.scenarios import SCENARIOS, ScenarioResult, run_scenario
from agent.chaos.trace import Trace, TraceEvent

__all__ = [
    "NetworkModel",
    "NetworkProfile",
    "SCENARIOS",
    "ScenarioResult",
    "Trace",
    "TraceEvent",
    "run_scenario",
]
