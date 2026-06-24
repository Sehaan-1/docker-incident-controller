"""Live chaos scenarios driven through the in-process five-node cluster.

Each test spins up five real Raft replicas (WAL on disk, real orchestrator and
executor) over a scriptable network, injects a fault and asserts the
invariants from ``docs/chaos-report.md``.

Runtime: the two always-on scenarios take a few seconds each. The full matrix
(partitions with an inverted split, both packet-loss profiles, the heal loop)
is gated behind ``CHAOS_FULL=1`` because a complete run is ~90 s:

    make chaos-test            # harness unit tests + baseline + leader kill
    CHAOS_FULL=1 make chaos-test
"""

from __future__ import annotations

import os

import pytest

from agent.chaos.scenarios import SCENARIOS, Invariant, run_scenario

FULL = os.environ.get("CHAOS_FULL") == "1"


def _assert_invariants(result, *, must_pass: set[str]) -> None:
    failed = [invariant for invariant in result.invariants if not invariant.passed]
    detail = "\n".join(f"  ✗ {i.name}: {i.detail}" for i in failed)
    assert result.passed, f"scenario {result.name} failed:\n{detail}"
    names = {invariant.name for invariant in result.invariants}
    assert must_pass <= names, f"missing invariants {must_pass - names}"
    for invariant in result.invariants:
        assert isinstance(invariant, Invariant)


def test_registry_covers_the_documented_scenarios():
    assert {
        "baseline",
        "partition_3v2_nginx",
        "partition_3v2_app",
        "partition_3v2_flip",
        "packet_loss",
        "packet_loss_saturated",
        "leader_kill",
        "heal_convergence",
        "recovery_benchmark",
    } <= set(SCENARIOS)


def test_unknown_scenario_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="unknown chaos scenario"):
        run_scenario("does-not-exist", tmp_path)


def test_baseline_remediates_exactly_once(tmp_path, monkeypatch):
    result = run_scenario("baseline", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={
            "zero_split_brain",
            "exactly_once",
            "strong_consistency",
            "fencing_monotonic",
            "incident_resolved",
        },
    )
    assert result.convergence["converged"] is True
    assert len(result.convergence["state_hashes"]) == 5


def test_partition_3v2_keeps_the_minority_out(tmp_path, monkeypatch):
    result = run_scenario("partition_3v2_nginx", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={
            "zero_split_brain",
            "minority_no_remediation",
            "minority_projection_frozen",
            "minority_did_not_commit",
            "exactly_once",
            "strong_consistency",
            "leader_lives_in_majority",
        },
    )
    assert len(result.measurements["minority"]) == 2
    assert len(result.measurements["majority"]) == 3
    assert result.measurements["partition_duration_s"] > 0


def test_packet_loss_does_not_duplicate_remediation(tmp_path, monkeypatch):
    result = run_scenario("packet_loss", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={
            "zero_split_brain",
            "exactly_once",
            "strong_consistency",
            "loss_actually_injected",
            "remediation_progressed_under_loss",
        },
    )
    assert 0.01 < result.measurements["observed_loss"] < 0.25


def test_concurrent_leader_kills_never_duplicate_and_measure_failover(tmp_path, monkeypatch):
    result = run_scenario("leader_kill", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={
            "zero_split_brain",
            "no_duplicate_on_failover",
            "strong_consistency",
            "failover_in_bounds",
        },
    )
    failovers = result.measurements["failovers"]
    assert len(failovers) == 2
    assert all(entry["elected"] for entry in failovers)
    assert all(0 < entry["failover_s"] < 2.0 for entry in failovers)
    # The first kill really lands mid-plan: after the old leader restarted the
    # container, before the plan is finished or verified.
    assert result.measurements["first_kill_mid_plan"] is True
    assert failovers[0]["mid_plan"] is True
    restarts = next(
        i for i in result.invariants if i.name == "no_duplicate_on_failover"
    ).data["restarts"]
    assert len(restarts) == 1
    assert restarts[0]["node"] == failovers[0]["killed"]

    kill_at = next(
        event["t"]
        for event in result.trace["events"]
        if event["kind"] == "fault" and event["detail"].get("fault") == "kill"
    )
    before = [e["tool"] for e in result.trace["executions"] if e["t"] < kill_at]
    after = [e["tool"] for e in result.trace["executions"] if e["t"] >= kill_at]
    assert "restart_container:nginx" in before
    assert "verify_health_stable" not in before
    # The takeover leader never repeats the restart the dead leader performed.
    assert not [tool for tool in after if tool.startswith("restart_container")]
    # The plan was cut off mid-flight: it never reached its health check, so the
    # product escalates to a human instead of blindly re-running the plan.
    assert "verify_health_stable" not in before
    assert result.measurements["incident_outcome"] == "NEEDS_HUMAN"


def test_recovery_benchmark_is_like_for_like(tmp_path, monkeypatch):
    result = run_scenario("recovery_benchmark", tmp_path, monkeypatch=monkeypatch, entries=200)
    _assert_invariants(
        result,
        must_pass={"recovery_same_or_newer_state", "snapshot_faster", "snapshot_smaller"},
    )


@pytest.mark.skipif(not FULL, reason="set CHAOS_FULL=1 for the whole scenario matrix")
def test_partition_with_inverted_split(tmp_path, monkeypatch):
    result = run_scenario("partition_3v2_flip", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={
            "zero_split_brain",
            "minority_no_remediation",
            "leader_island_failover",
            "exactly_once",
            "strong_consistency",
        },
    )
    flip = result.measurements["flip"]
    assert flip["old_leader_lease_lost"] is True
    assert flip["old_leader_executions_after_flip"] == []


@pytest.mark.skipif(not FULL, reason="set CHAOS_FULL=1 for the whole scenario matrix")
def test_app_crash_loop_partition(tmp_path, monkeypatch):
    result = run_scenario("partition_3v2_app", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={"zero_split_brain", "exactly_once", "strong_consistency"},
    )
    assert result.measurements["target"] == "app"


@pytest.mark.skipif(not FULL, reason="set CHAOS_FULL=1 for the whole scenario matrix")
def test_saturated_network_needs_widened_timers(tmp_path, monkeypatch):
    result = run_scenario("packet_loss_saturated", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={"zero_split_brain", "exactly_once", "remediation_progressed_under_loss"},
    )
    assert result.measurements["timers"] == "slow"


@pytest.mark.skipif(not FULL, reason="set CHAOS_FULL=1 for the whole scenario matrix")
def test_heal_convergence_and_crash_replay(tmp_path, monkeypatch):
    result = run_scenario("heal_convergence", tmp_path, monkeypatch=monkeypatch)
    _assert_invariants(
        result,
        must_pass={"strong_consistency", "durable_replay_after_crash"},
    )
    assert result.measurements["restarted"]["state"] != "STOPPED"
