<div align="center">
  <img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/FastAPI-009688?style=for-the-badge&logo=fastapi&logoColor=white" alt="FastAPI">
  <img src="https://img.shields.io/badge/gRPC-244c5a?style=for-the-badge&logo=grpc&logoColor=white" alt="gRPC">
  <img src="https://img.shields.io/badge/SQLite-003B57?style=for-the-badge&logo=sqlite&logoColor=white" alt="SQLite">
</div>

<h1 align="center">Docker Incident Controller</h1>

<p align="center">
  <strong>A self-healing agent for local Docker containers — with a Raft-replicated control plane,<br>
  fencing tokens that stop zombie leaders, and a chaos suite that proves it under partitions and kills.</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/License-MIT-green.svg" alt="License">
  <a href="https://github.com/Sehaan-1/docker-incident-controller/actions/workflows/ci.yml"><img src="https://github.com/Sehaan-1/docker-incident-controller/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/Tests-244%20unit-yellow.svg" alt="244 unit tests">
  <img src="https://img.shields.io/badge/Status-Experimental-yellow.svg" alt="Status">
</p>

<p align="center">
  <a href="#getting-started">Quickstart</a> ·
  <a href="#replicated-consensus-raft">Raft consensus</a> ·
  <a href="#chaos-testing-suite-agentchaos-chaos">Chaos suite</a> ·
  <a href="#project-structure">Project structure</a> ·
  <a href="#development--testing">Development</a>
</p>

---

## What It Is

The Docker Incident Controller is an experimental Python agent that observes Docker containers through a least-privilege socket proxy, matches anomalies to a small set of known failure signatures (an Nginx configuration error, an app crash-loop), and runs predefined remediation plans such as restoring the known-good config and restarting the container.

It runs in three modes:

| Mode | How | Guarantees |
| :--- | :--- | :--- |
| **Standalone** | `docker compose up` (default) | Single worker polls, persists incidents to SQLite, remediates. |
| **Raft cluster** | `-f docker-compose.raft.yml` overlay | 3–5 replicas elect one leader; only the leader remediates, every action carries a fencing token, reads are quorum-checked. |
| **Chaos drills** | `make chaos-run` / `make chaos-docker` | A scriptable fault harness drives partitions, packet loss and leader kills against a 5-node cluster and asserts safety invariants. |

```bash
docker compose up --build          # standalone demo: broken nginx → detected → fixed → restarted
make demo                          # same, scripted end-to-end (also the CI smoke job)
```

```mermaid
graph TD
    subgraph Sandbox Environment
        App[App Container]
        Nginx[Nginx Container]
        DSP[docker-socket-proxy]
    end
    
    subgraph Incident Controller
        Orchestrator[Remediation Orchestrator]
        API[FastAPI Read-Only API]
        Registry[Planner Registry]
        SM[Incident State Machine]
        DB[(SQLite Store)]
    end
    
    Orchestrator -- "TCP (Internal Net)" --> DSP
    DSP -- "Secured Socket" --> DockerSocket[(Docker Socket)]
    
    Orchestrator -- "Atomic Pipeline" --> DB
    Orchestrator -- "Transitions" --> SM
    Orchestrator -- "Strategy Dispatch" --> Registry
    API -- "Query" --> DB
```

## System Implementation

| Component | Technical Description |
| :--- | :--- |
| **Transport Security** | Uses `docker-socket-proxy` over an internal TCP network instead of a raw `/var/run/docker.sock` mount to limit privileges. |
| **Orchestrator** | A dedicated `RemediationOrchestrator` coordinates the `Observe → Detect → Persist → Plan` pipeline cleanly. |
| **Pipeline Atomicity** | The pipeline runs inside a single `SQLiteStore.transaction()` context to avoid partial state writes and TOCTOU vulnerabilities. |
| **Deduplication** | Unique constraints and `INSERT OR IGNORE` ensure identical concurrent observations don't create duplicate incidents. |
| **Planner Registry** | A dynamic strategy pattern (`PlannerRegistry`) maps anomalies against discrete rule classes (e.g., `AppCrashLoopPlanner`) and decorators (`RetryAwarePlanner`, which injects fallback tools like `noop`). |
| **Failure Resiliency** | An `IncidentStateMachine` manages lifecycles, retrying failed remediations with exponential backoff up to 3 times via the orchestrator. |
| **Security Boundaries** | Uses `pathlib.Path.resolve` to prevent directory traversal during file-read/write tool operations. |
| **Config Separation** | `Dockerfile` cleanly separates code from configuration by relying on Docker `volumes` (bind mounts) instead of statically baking configurations into the image. |
| **Code Hygiene** | DRY principles are enforced (e.g., centralized `build_docker_client` factory), and the package architecture is cleanly scoped with complete module hierarchies. |
| **Raft Replication** | A 3–5 node Raft cluster (`agent/raft/`) elects one leader; only that leader runs the observe → detect → plan → execute pipeline. Elections use randomized 150–300 ms timeouts, heartbeats run every 50 ms, and entries commit on a quorum (`N/2 + 1`). |
| **Fencing Tokens** | Every remediation action carries a monotonic `(term, log_index)` token issued by the Raft log. A partitioned ex-leader can never execute a duplicate restart because the shared fencing authority rejects tokens older than the newest leader's. |

---

## Replicated Consensus (Raft)

A single controller is a single point of failure: if it dies, nothing remediates;
if two copies run, they race and execute each restart twice. `agent/raft/`
replaces the single-node polling loop with a small Raft cluster in which **only
the elected leader touches the pipeline**.

```mermaid
graph TD
    subgraph Cluster
        A1[agent-1<br/>FOLLOWER] -->|RequestVote / AppendEntries<br/>gRPC + protobuf| A2[agent-2<br/>LEADER]
        A3[agent-3<br/>FOLLOWER] -->|RequestVote / AppendEntries| A2
        A1 <-->|heartbeat| A3
    end

    A2 -->|"leader-only"| Pipe[Observe → Detect → Persist → Plan → Execute]
    Pipe -->|propose commands| A2
    A2 -->|replicate| A1
    A2 -->|replicate| A3
    A1 --> DB1[(WAL + snapshot 1)]
    A2 --> DB2[(WAL + snapshot 2)]
    A3 --> DB3[(WAL + snapshot 3)]
    Pipe -->|authorize tool| Fence[(Shared fencing watermark)]
```

### Protocol (`proto/raft.proto`)

Three RPCs, generated into `agent/raft/raft_pb2*.py` (checked in — `make proto`
regenerates them, `protoc` is not needed to run the agent):

| RPC | Direction | Fields |
| :--- | :--- | :--- |
| `RequestVote` | candidate → voter | `term`, `candidate_id`, `last_log_index`, `last_log_term` |
| `AppendEntries` | leader → follower | `term`, `leader_id`, `prev_log_index`, `prev_log_term`, `entries`, `leader_commit` |
| `InstallSnapshot` | leader → lagging follower | `term`, `leader_id`, CRC-protected snapshot (last included index, term and compressed state) |

Responses carry the responder's `term` so a stale leader or candidate steps down
immediately, plus `vote_granted` / `success` / `match_index` for election and
commit tracking.

### Durable state and linearizable reads

`Store` separates the pipeline from persistence. Standalone mode still uses
`SQLiteStore`. In Raft mode, `RaftStore` submits commands for detection batches,
incident transitions, plans and action records, and waits for **quorum commit**.
Each replica applies only committed commands to a private in-memory SQLite
projection, reusing `IncidentStateMachine` checks. Timestamps and ID seeds come
from the proposal. Replay never runs remediation tools. The shared SQLite file
is used only for external action fencing; existing standalone incidents are **not**
automatically imported into a new Raft cluster.

`raft.wal` stores CRC32-protected records for terms, votes, entries and commit
boundaries. A conflicting entry replaces the suffix from its index on replay.
Changes are fsynced before success. Recovery discards an unterminated final
append, but refuses a complete record with a bad CRC. At the threshold, a
checkpoint containing the compressed database, Raft metadata and any uncommitted
suffix replaces the WAL in one atomic rename (file and directory fsync). Later
entries append to that same file. A lagging follower installs the checkpoint
and resumes replication from its absolute index. Use a persistent directory
with a **single writer per replica**; do not copy or reuse another node's WAL.

Run `python -m agent.core.service` for the worker and API together. Every data
GET, including `/incidents`, requires a committed current-term marker and a
fresh quorum of leader heartbeats (ReadIndex). Followers and isolated leaders
return HTTP **503**, with a leader ID hint when known. Retry on another replica;
`/healthz` is a process check, not a leadership check.

### Roles and timing (`agent/raft/node.py`)

| Concern | Implementation |
| :--- | :--- |
| **States** | `FOLLOWER` → `CANDIDATE` → `LEADER` (plus `STOPPED` for crash simulation). |
| **Election** | Randomized timeout (default 150–300 ms, configurable). On expiry the node increments its term, votes for itself and requests votes. A candidate with a stale log is refused (election restriction). |
| **Heartbeats** | The leader sends `AppendEntries` every 50 ms, piggy-backing uncommitted entries and its `leader_commit`. |
| **Commit tracking** | An entry commits once it is stored on `N/2 + 1` nodes *and* belongs to the leader's current term; followers advance their commit index from `leader_commit`. |
| **Leader lease** | A leader that has not heard from a quorum for one minimum-election-timeout steps down, so a partitioned leader stops believing it is leader. |
| **Log** | In-memory, starting with a sentinel entry at index 0; each new leader appends a no-op marker whose index seeds the fencing epoch. |

### Fencing tokens (`agent/raft/fencing.py`, `agent/executor/runner.py`)

Terms alone are not enough: a leader that is partitioned for a few hundred
milliseconds may still *think* it leads. Every remediation action therefore
carries a monotonic token:

```
FencingToken(term, log_index)     # term of the leader, index of its action entry
```

* `RaftRemediationFence.authorize()` appends an `action` command to the Raft log
  and waits for commit before returning `(term, index)`.
* The shared `FencingAuthority` (SQLite in the demo, compare-and-swap on one row)
  only accepts tokens at or above its high-water mark — anything older raises
  `StaleFencingToken`.
* A node that lost leadership raises `NotLeaderError` before a token is issued.
* Tokens are persisted with each action row (`actions.fencing_term`,
  `actions.fencing_index`) and surfaced as `ActionRecord.fencing_token`.

When fencing refuses an action, nothing is executed: the incident becomes
`FAILED` (`leadership_lost`) if the plan had not started, or `NEEDS_HUMAN` when a
partially applied plan was interrupted. The new leader can then safely retry.

### Running a cluster

```bash
# 3 replicas + targets (adds agent-1..3 on ports 8001-8003, shares agent_data)
docker compose -f docker-compose.yml -f docker-compose.raft.yml up --build

# failover drill
docker compose -f docker-compose.yml -f docker-compose.raft.yml stop agent-1
curl -fsS http://localhost:8002/incidents || curl -fsS http://localhost:8003/incidents
```

For the five-node HA control plane, use the dedicated overlay. Raft gRPC is
private to the internal `raft_internal` network; ports 8001–8005 expose only the
read-only HTTP API. Each replica has its own persistent `/raft` volume, while
the shared `agent_data` volume remains the external SQLite fencing authority.

```bash
docker compose -f docker-compose.yml -f docker-compose.ha.yml up --build

# Inspect any replica, including followers. The status endpoint does not require
# a quorum read and reports the last leader view, quorum, and replication lag.
curl -fsS http://localhost:8001/cluster/status
curl -fsS http://localhost:8005/cluster/status

# Five-node quorum tolerates two unavailable replicas.
docker compose -f docker-compose.yml -f docker-compose.ha.yml stop agent-1
```

`GET /cluster/status` is a local, read-only diagnostic: leaders include their
per-peer replication progress; followers report the most recent leader identity
and health metadata received in a heartbeat, plus their own log/commit lag.
Scrape `/metrics` on each API port for `raft_term`, `raft_is_leader`,
`raft_commit_index`, `raft_elections_total`, and
`raft_snapshot_duration_seconds` alongside the incident metrics.

Bare metal:

```bash
pip install -e ".[raft,dev]"
RAFT_NODE_ID=agent-1 RAFT_PEERS=agent-2=127.0.0.1:19002,agent-3=127.0.0.1:19003 \
RAFT_BIND_ADDRESS=127.0.0.1:19001 python -m agent.core.service
```

| Variable | Default | Meaning |
| :--- | :--- | :--- |
| `RAFT_NODE_ID` | *(unset)* | Identity of this replica. Setting it (or `RAFT_PEERS`) enables Raft mode. |
| `RAFT_DATA_DIR` | `raft/<node-id>` beside `INCIDENT_DB_PATH` | Per-replica WAL and checkpoint directory. |
| `RAFT_SNAPSHOT_THRESHOLD` | `1000` | Applied entries since the last checkpoint. |
| `RAFT_PEERS` | *(empty)* | Other replicas as `node-id=host:port` entries, or Compose-style `host:port` entries (host becomes node ID). Never list this node. |
| `RAFT_BIND_ADDRESS` / `RAFT_PORT` | `0.0.0.0:19001` | Where the gRPC Raft service listens (`50051` in the five-node HA overlay). |
| `RAFT_ELECTION_TIMEOUT_MIN_MS` / `MAX_MS` | `150` / `300` | Randomized election window. |
| `RAFT_HEARTBEAT_INTERVAL_MS` | `50` | Leader heartbeat period (must be below the minimum election timeout). |

Only the leader runs observation and remediation. Startup recovery
(`IN_PROGRESS → NEEDS_HUMAN`) is the new term's replicated leadership marker,
not a local mutation on follower startup.

### Verifying

```bash
make raft-test
# SIGKILL recovery and median reopen time with/without compaction:
pytest -s tests/unit/test_raft_durability.py
```

The suite spins up in-process 3- and 5-node clusters (deterministic queued
transport, manual ticks) plus a real 3-node cluster over localhost gRPC, and
asserts:

* exactly one leader is elected and every follower adopts it;
* a leader steps down on a higher term (from `RequestVote` and `AppendEntries`);
* an entry only commits with a quorum, never in a minority partition;
* a crashed leader triggers re-election with a higher term, and no election
  succeeds without a quorum;
* every executed action carries an increasing fencing token, and a zombie leader
  is refused before it can reach the restart tool;
* only one replica's leadership gate is open at a time;
* with three live replicas and a broken nginx, the container is restarted
  **exactly once** and every action of the single plan carries an increasing
  token from one leader epoch (see `tests/unit/test_raft_pipeline_e2e.py`).

---

## Chaos Testing Suite (`agent/chaos/`, `chaos/`)

`fault_injection/` breaks one target by hand. The chaos suite automates it: it
drives a **five-node Raft cluster** through partitions, packet loss and leader
kills, and proves the safety properties from `docs/chaos-report.md` on every run.

```bash
make chaos-run          # full in-process suite, regenerates docs/chaos-report.md
make chaos-test         # fast gate (harness units + 4 live scenarios)
CHAOS_FULL=1 make chaos-test
make chaos-docker       # same scenarios on the live 5-replica Compose stack
```

| Scenario | Fault | Proves |
| :--- | :--- | :--- |
| `baseline` | broken nginx, clean network | exactly one restart, 5/5 replicas converge |
| `partition_3v2_nginx` / `_app` | `docker network disconnect` 3 vs 2 mid-remediation, nginx config vs app crash-loop | minority does not remediate, does not commit, rows frozen |
| `partition_3v2_flip` | split inverted so the **leader** is trapped with one follower | quorum island re-elects; trapped leader loses its lease and executes nothing |
| `packet_loss` / `packet_loss_saturated` | `tc netem delay 50ms 10ms loss 10%` (and 60 ms / 5% with widened timers) | remediation still completes exactly once under loss |
| `leader_kill` | kill the leader mid-plan, then its successor | no duplicate restart, safe escalation, measured failover latency per kill |
| `heal_convergence` | 3 partition flips + a crash, restart from WAL | identical state-machine hash on every survivor |
| `recovery_benchmark` | reopen 1000-command WAL with/without checkpoint | snapshot vs full-WAL recovery speedup |

**Measured (regenerate with `make chaos-run`; numbers in
[`docs/chaos-report.md`](docs/chaos-report.md)):**

* leader failover **≈ 0.19 s** per kill (median, two kills; min ≈ 0.17 s),
  with **one** restart across both kills (no duplicate remediation);
* snapshot recovery **≈ 25–35× faster** (≈ 39 ms → ≈ 1.1 ms) with a **≈ 105×**
  smaller WAL after checkpointing the same 1000-command workload;
* **56/56** invariant checks across 9 scenarios, including `zero_split_brain`
  (no execution outside a live leadership epoch, none inside an overlap window).
  A leader killed with a plan half-applied escalates to `NEEDS_HUMAN` and is
  never retried blindly (`mid_plan_kill_escalates_safely`);

How it works and why each invariant is honest:
[`docs/chaos-notes.md`](docs/chaos-notes.md). The in-process backend runs real
`RaftStore` replicas (real WALs, real orchestrator, real fencing) over a
scriptable network; `--mode docker` repeats the drill on the real Compose stack,
with `chaos/netem.sh` applying qdiscs from a privileged helper in the target's
network namespace.

---

## Getting Started

**IMPORTANT:**
The deployment relies on Docker Compose and an isolated Python virtual environment. Python 3.11+ is required.

<details>
<summary><strong>Required Environment Variables</strong></summary>

```env
# Agent → docker-socket-proxy (Compose sets this; bare metal may omit it
# and fall back to DOCKER_SOCKET_PATH=/var/run/docker.sock)
DOCKER_HOST=tcp://docker-socket-proxy:2375
DOCKER_SOCKET_PATH=/var/run/docker.sock
# Where incidents/observations/actions are persisted (SQLite)
INCIDENT_DB_PATH=.data/incidents.sqlite3
# Observation loop period, seconds (default 2)
AGENT_POLL_INTERVAL_S=2
# Health probe the observer checks (default http://nginx/health)
HEALTH_URL=http://nginx/health
# Read-only API bind (agent.core.service only; defaults 0.0.0.0:8000)
API_HOST=0.0.0.0
API_PORT=8000

# Optional: join a Raft cluster (all three must be set per replica)
RAFT_NODE_ID=agent-1
RAFT_PEERS=agent-2=agent-2:19001,agent-3=agent-3:19001
RAFT_BIND_ADDRESS=0.0.0.0:19001
```

See [`.env.example`](.env.example) for the minimal bare-metal set and the
Raft table above for the full `RAFT_*` variables.
</details>

### 1. Installation

```bash
# Create and activate an isolated virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install the package and development dependencies
pip install -e ".[dev]"
```

### 2. Run the Sandbox Stack

Initialize the agent, the target applications (e.g., Nginx and the Python application), and the TCP socket proxy.

```bash
docker compose up --build
```

#### Exposed Endpoints

The API is read-only (`agent/api/main.py`). In Raft mode every data endpoint
below requires a quorum read and returns **503** on followers/isolated leaders
(retry another replica); `/cluster/status` stays available everywhere.

| Service | URL | Description |
| :--- | :--- | :--- |
| **Health** | `http://localhost:8000/healthz` | Process liveness only — *not* a leadership check. |
| **Metrics** | `http://localhost:8000/metrics` | Prometheus metrics (incidents + `raft_*`). |
| **Incidents** | `http://localhost:8000/incidents?status=RESOLVED` | List incidents, optionally filtered by status. |
| **Incident detail** | `http://localhost:8000/incidents/{incident_id}` | One incident record (404 if unknown). |
| **Actions** | `http://localhost:8000/actions?incident_id=…` | Remediation actions taken, incl. fencing token in Raft mode. |
| **Observations** | `http://localhost:8000/observations?limit=100` | Raw container states and health-check outputs (limit 1–500). |
| **Cluster status** | `http://localhost:8000/cluster/status` | Local Raft state, leader identity, quorum view, replication lag; available on followers. |
| **OpenAPI docs** | `http://localhost:8000/docs` | Interactive FastAPI schema. |
| **App Health** | `http://localhost:8080/health` | The health endpoint of the target application. |

### 3. Fault Injection Demo

You can artificially trigger an anomaly within the sandbox to see the agent detect and fix it.

**TIP:** Run `docker compose logs -f agent` in a separate terminal to watch the state transitions and remediation plan execute.

**Unix:**
```bash
sh fault_injection/break_nginx_config.sh
sh fault_injection/enable_app_crash.sh
```

**Windows:**
```powershell
.\fault_injection\break_nginx_config.ps1
.\fault_injection\enable_app_crash.ps1
```

To manually reset the sandbox:
```bash
docker compose down --volumes
docker compose up --build
```

---

## State Machine Lifecycle

The `IncidentStateMachine` ensures valid transitions between states.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> OPEN
    OPEN --> PLANNED
    PLANNED --> IN_PROGRESS
    IN_PROGRESS --> RESOLVED
    IN_PROGRESS --> FAILED
    FAILED --> OPEN : Retry (Max 3)
    FAILED --> NEEDS_HUMAN : Attempts Exhausted
    IN_PROGRESS --> NEEDS_HUMAN : Unsafe/Unknown
```

On startup, any incident left in the `IN_PROGRESS` state due to a shutdown is transitioned to `NEEDS_HUMAN` or `FAILED` to prevent unsafe resumption of tasks. In Raft mode this recovery runs when a replica *becomes* leader (never on a follower), so a restart cannot clobber the live leader's in-flight work.

---

## Known Limitations

**WARNING:**
This system is an experimental proof-of-concept. The following constraints apply:

- **Restricted Mounts**: The agent requires direct write access to local `runtime` and `nginx_conf` volume mounts to execute fixes. This bypasses standard orchestrator configurations and introduces a file-system attack surface.
- **Snapshot size**: Compaction bounds replay work, not observation history. The projection must fit in memory. Snapshotting is synchronous; the unary gRPC message limit is 128 MiB, including compressed state. Pre-vote is not implemented.
- **Shared fencing authority**: The demo uses the same `INCIDENT_DB_PATH` across replicas for the external remediation watermark, not for incident replication.
- **Single Node Mode Still Exists**: Without `RAFT_NODE_ID` the agent runs the original single-instance loop; running several such workers concurrently still causes duplicate execution.
- **Predefined Rule Scope**: Only handles explicitly hardcoded failure signatures. It does not use LLMs or dynamic heuristics to explore unknown anomalies.
- **Docker Dependency**: Tightly coupled to the Docker API syntax. It does not support Kubernetes or containerd natively.
- **Transient Error Resilience**: While the loop skips temporarily faulty containers, prolonged unavailability of the `docker-socket-proxy` will halt observation entirely.
- **Chaos harness scope**: the in-process backend replaces Docker with a deterministic fake sandbox (the observer/executor/fencing/consensus code is real), and `--mode docker` requires Docker plus a privileged helper for `tc netem`. Raft timers are tuned for a local network; the cross-region profile in the report shows the tuning change this implies.

---

## Project Structure

```
agent/
  api/          Read-only FastAPI service (incidents, actions, observations, /cluster/status, /metrics)
  core/         worker + combined service entrypoints, logging, Prometheus metrics
  observer/     Docker socket client + health probe → ObservationsBundle
  detector/     Failure-signature rules (NGINX_CONFIG_ERROR, APP_CRASH_LOOP)
  planner/      PlannerRegistry + strategies (nginx, app_crash, retry_aware)
  pipeline/     RemediationOrchestrator: Observe → Detect → Persist → Plan → Execute
  executor/     Plan runner, gated on Raft leadership / fencing tokens
  tools/        Allowlisted remediation tools (config restore, restart) with path guards
  storage/      SQLiteStore (standalone) and RaftStore (replicated projection)
  models/       Incident/action/observation records + IncidentStateMachine
  raft/         Raft node, WAL + snapshots, gRPC transport, fencing, ReadIndex runtime
  chaos/        Fault harness: network, sandbox, scenarios, consistency checks, runner backend
chaos/          Runner CLI + shell helpers (partition / netem / reset) for the live stack
proto/          raft.proto — RequestVote / AppendEntries / InstallSnapshot (stubs checked in)
services/       Sandbox targets: app (crash-loop demo) and nginx (config-error demo)
fault_injection/ Manual breakers: break_nginx_config.*, enable_app_crash.*
tests/
  unit/         244 tests — pipeline, API, Raft protocol/cluster/fencing/durability, chaos harness
  integration/  Live-Docker self-heal and boundary-guard tests
docs/           chaos-report.md (measured results) · chaos-notes.md (invariant rationale)
docker-compose.yml        Standalone stack (agent + app + nginx + socket proxy)
docker-compose.raft.yml   3-replica Raft overlay        docker-compose.ha.yml  5-node HA overlay
Makefile                  test / raft-test / chaos-* / demo / lint targets
```

## Development & Testing

Requires Python 3.11+ (`pip install -e ".[dev]"` pulls in the Raft/`grpcio`
deps and `grpcio-tools` for `make proto`).

```bash
make lint        # ruff check .            (line-length 100, target py311)
make test        # pytest tests/unit       (244 tests; also `make unit`)
make raft-test   # Raft protocol, cluster, fencing, gRPC, durability, pipeline e2e
make chaos-test  # fast chaos gate: harness units + 4 live scenarios
make chaos-run   # full in-process suite → docs/chaos-report.md + measurements JSON
make chaos-docker# same scenarios against the live 5-replica Compose stack
make integration # pytest tests/integration (needs Docker)
make demo        # scripted end-to-end: break nginx, watch it self-heal
make proto       # regenerate agent/raft/raft_pb2*.py from proto/raft.proto
```

CI (`.github/workflows/ci.yml`, Python 3.12) runs four jobs on every push/PR:
**unit** (ruff + `pytest tests/unit`), **chaos** (full in-process suite,
report uploaded as an artifact), **integration**, and **smoke** (`make demo`).

## License

MIT — see [`LICENSE`](LICENSE).
