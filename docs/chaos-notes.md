# Chaos engineering notes

`docs/chaos-report.md` is **generated** by `python chaos/run_suite.py`; this file
is the human companion that explains how the harness is built, what each
invariant actually tests in the code, and how to reproduce or extend a run.

---

## 1. Layout

```
agent/chaos/
  network.py       NetworkModel: partitions, per-link delay/jitter, seeded loss,
                   per-node counters (sent/delivered/dropped)
  cluster.py       ChaosCluster: 5 real RaftStore replicas + real orchestrator,
                   real node ticker threads, one network pump thread
  sandbox.py       FakeSandbox: the nginx/app containers as the observer sees them,
                   plus tool shims that record who executed what, in which epoch
  injection.py     SimulatedFaults / SandboxFaults: break_nginx_config + app crash
                   flag, mirroring fault_injection/*.sh
  consistency.py   canonical state-machine hashing + log comparison
  trace.py         leadership/fault timeline, overlap detection, MTTR extraction
  bench.py         full-WAL vs snapshot recovery benchmark
  scenarios.py     the scenarios and every invariant check
  report.py        Markdown renderer (tables, matrix, timelines)
  docker_runner.py live Compose backend (docker network disconnect, tc netem)

chaos/
  run_suite.py     CLI: --mode in-process | docker
  netem.sh         tc netem helper (privileged helper in the container's netns)
  partition.sh     docker network disconnect/connect 3-vs-2 drill
  reset_sandbox.sh restore nginx config + runtime flags, wait for health

tests/unit/test_chaos_harness.py     fast unit tests of the harness pieces
tests/unit/test_chaos_scenarios.py   live scenarios (CHAOS_FULL=1 for all nine)
```

### Why the harness runs a *real* cluster

The only thing the in-process mode fakes is the Docker engine. Every replica is
a real `RaftStore`: a real WAL on disk, the real `IncidentStateMachine`
projection, the real `RemediationOrchestrator`, the real executor and fencing
authority. The network is faked at the `Transport` interface — the same
interface gRPC implements — so elections, commit counting, leases and
`InstallSnapshot` all run production code.

That matters for the claims: a test that pokes a mock Raft cannot say anything
about split brain. Here the cluster actually re-elects, actually refuses
minority commits, and actually replays WALs.

### Concurrency model (why it is threaded)

`RaftNode` is written for a threaded server: its ticker thread drains inbound
messages, and `submit_committed` blocks until a quorum acknowledges. A
single-threaded pump (tick every node, then run pipelines) deadlocks by
construction: the leader blocks waiting for followers whose messages are only
delivered by the next tick. The harness therefore mirrors production:

* every node runs its own `RaftNode.start()` ticker thread,
* one extra thread advances the network clock (`NetworkModel.pump`),
* the scenario thread runs one *gated* pipeline pass per replica per step,
  which is exactly the body of `RemediationOrchestrator.run_polling_loop`.

`NotLeaderError` raised between the gate check and the proposal is handled
exactly as the worker loop handles it: the pass is abandoned.

### Same-process replicas and deterministic IDs

`_Projection` derives incident IDs from the proposing command's UUID so that
every replica replays the identical ID. In production each replica is its own
process, so the seed is process-local. In one process, two replicas proposing at
the same instant would mint the same ID. The harness gives every command a
`uuid5` in a shared namespace per replica (`ClusterConfig.uuid_namespace`
plus the node id), which keeps replay deterministic *and* collision-free —
without touching the production code path.

### Hermetic runs, and killing a leader *mid-plan*

Two harness rules exist because breaking them produced results that were wrong
rather than merely noisy:

* **Every scenario starts from an empty data directory.** The first version
  reused `docs/.chaos-work/`, so replicas recovered the previous run's WAL and
  began at `term=15, log_index=3833` before the scenario did anything. Failover
  timings then included a catch-up, and a run could pass or fail depending on
  its predecessor. `_new_context` now deletes the directory first; a full suite
  drops from ~12 s to ~4 s per leader-kill scenario as a side effect.
* **`leader_kill` kills the leader from inside the executing plan.** A
  `FakeSandbox` tool hook fires on `restart_container`, kills the leader's node
  in that instant, and lets the plan continue on a node that is no longer
  leader. That is the only way to guarantee the kill lands after the container
  was restarted but before the plan finished. Waiting for `IN_PROGRESS` from the
  scenario thread is not enough: the plan can complete inside a single
  `advance()` chunk, so the kill arrives late and the claim is a fiction.
  The plan then hits the fencing gate, is refused, and the incident escalates to
  `NEEDS_HUMAN` (`abort_for_fencing`: `step_index > 0` ⇒ do not re-run a
  partially applied plan automatically). That is the correct behaviour, so the
  invariant is `mid_plan_kill_escalates_safely`, not "resolved". The
  `first_kill_mid_plan` measurement is derived from the trace (a restart
  executed, no health check before the kill), never from a flag.

---

## 2. The invariants, and the code behind them

| Invariant | What the harness does | Where it is enforced in the product |
| :--- | :--- | :--- |
| `zero_split_brain` | Attributes every tool execution to `(node, leadership_generation)` from the node's own leadership listener; fails if an execution falls outside a live window, or inside an overlap between two nodes' leases, or if any target is restarted twice. | `RaftNode.is_leader()` lease + `RaftLeadershipGate` + `RaftRemediationFence.authorize()` + `FencingAuthority` CAS. |
| `exactly_once` | Counts `restart_container:<role>` executions recorded by the tool shims. | `IncidentStateMachine` CAS on `version`, one active incident per type, fencing token uniqueness. |
| `strong_consistency` | Pauses the pipeline, waits until every live replica's `last_applied` is equal, then compares a SHA-256 over incidents, plans, observations and actions (fencing tokens included) and the log from the highest snapshot base. | Raft log matching + `_advance_commit_locked` + `_apply_committed_locked`. |
| `minority_no_remediation` | Records executions per node while partitioned. | Lease expiry (`_lease_valid_locked`) makes `is_leader()` false in the minority. |
| `minority_projection_frozen` | Snapshots the minority's incident rows before/after the split. | A minority cannot commit, so `_commit_locked` never advances. |
| `minority_did_not_commit` | Minority commit index must be exactly the value at split time while the majority keeps committing. | Quorum commit counting (`replicated >= N/2 + 1`). |
| `leader_lives_in_majority` / `leader_island_failover` | After the split (and after the inverted split), checks which node holds a lease; the trapped ex-leader must lose its lease and run nothing. | Randomized election timeouts + lease step-down + fencing watermark. |
| `loss_actually_injected` | Compares the configured loss with `NetworkModel.observed_loss()`. | — (harness truthfulness check) |
| `remediation_progressed_under_loss` | The cluster still elects and resolves the incident under 10% loss / 50 ms delay. | Retries are bounded: `MAX_REPLICATION_RETRIES`, `MAX_ATTEMPTS`, `wait_for_commit` timeout. |
| `no_duplicate_on_failover`, `failover_in_bounds` | Kills the leader mid-remediation, then its successor; extracts failover latency from the leadership timeline. | New term, new leadership marker, monotonically increasing fence token. |
| `durable_replay_after_crash` | Crashes a follower, restarts it from its own WAL, waits for catch-up, compares hashes with the quorum. | `WAL.recover()` (CRC + torn-tail truncation) + `InstallSnapshot`. |
| `recovery_same_or_newer_state`, `snapshot_faster`, `snapshot_smaller` | Copies the same WAL directory, reopens one copy with a 10⁹ snapshot threshold and one checkpointed at 200, medians of 3. | `Snapshot` + `WAL.compact()` (atomic rename + directory fsync). |

### "I see `concurrent_leader_windows` in the JSON — is that split brain?"

No. A partitioned ex-leader keeps `state = LEADER` until its lease expires
(default: the minimum election timeout). The timeline records those overlap
windows on purpose, then `zero_split_brain` proves **nothing executed inside
them**: no tool call carries a `(node, generation)` that was not lease-holding
at that instant, and no target was ever restarted twice. That is the property
that actually matters; hiding the overlap would hide the reason leases exist.

---

## 3. Reproducing every number

```bash
# Everything, in-process, ~60 s on a laptop; writes docs/chaos-report.md
make chaos-run

# Fast CI gate: harness units + baseline, partition, loss, leader kill
make chaos-test

# Whole matrix (adds inverted split, app crash loop, both loss profiles, heal)
CHAOS_FULL=1 make chaos-test

# One scenario, keep the JSON
python chaos/run_suite.py --scenarios leader_kill --json docs/leader-kill.json

# Against the live five-node Compose stack (needs Docker + CAP_NET_ADMIN helper)
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build
make chaos-docker
```

Manual drills, mirroring the automation:

```bash
# 3-vs-2 partition around agent-1/agent-2, then heal
ACTION=isolate NODES=agent-1,agent-2 make chaos-partition
ACTION=heal    NODES=agent-1,agent-2 make chaos-partition

# tc netem delay 50ms ±10ms, 10% loss on one replica
CONTAINER=docker-incident-controller-agent-1-1 make chaos-netem

# restore the sandbox after a drill
make chaos-reset
```

Every measurement in the report is a median or an individual sample, never an
average over heterogeneous runs:

* **failover** — one row per kill: killed node, new leader, new term, elapsed
  wall-clock from `node.stop()` to a different node holding a lease.
* **recovery** — median of three reopens per mode, same directory, same
  workload; the checkpointed copy is compared against the full copy, not against
  a different history.
* **packet loss** — configured vs observed drop rate over all sends, plus the
  message counts.

---

## 4. Tuning notes (what the report does *not* hide)

* **Timers vs latency.** A one-way delay approaching the minimum election
  timeout (150 ms here) makes heartbeat round trips outlive the leader lease, so
  the cluster churns. `packet_loss_saturated` deliberately widens the timers
  (300–600 ms election, 100 ms heartbeat) and reports it as
  `"timers": "slow"`; the default profile runs with production timers.
* **Restart is a fault edge.** The fault scripts restart the target after
  writing the bad config/flags, because the app reads flags only at startup.
  The harness counts that restart as part of the fault (`fault_injection_restart`),
  not as a remediation, and `exactly_once` only counts `restart_container` tool
  executions recorded by the allowlisted tool.
* **Health verification is simulated in-process.** The real
  `verify_health_stable` polls the sandbox for 20 s; the fake returns the
  sandbox's health immediately, which shortens scenarios but does not change any
  ordering or safety property. `--mode docker` exercises the real 20 s window.
* **Snapshot threshold in scenarios is 1000**, so partition/failover scenarios
  usually exercise pure log replication; the compaction path is covered
  explicitly by `recovery_benchmark` and `tests/unit/test_raft_durability.py`.

---

## 5. Extending

Add a scenario by writing a function in `agent/chaos/scenarios.py` that builds a
context, injects faults through `context.cluster` / `context.sandbox`, then
returns `_result(...)` with a list of `Invariant`s. Register it in `SCENARIOS`
and it is automatically in the pytest matrix, the CLI, the report and CI.

Invariant helpers live next to the scenarios (`check_zero_split_brain`,
`check_exactly_once`, `check_fencing_monotonic`, `check_strong_consistency`) so
a new scenario asserts them the same way the existing ones do.
