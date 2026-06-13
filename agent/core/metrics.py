from prometheus_client import Counter, Gauge, Histogram

INCIDENT_CREATED_COUNT = Counter(
    "incident_created_total", "Total number of incidents created", ["type"]
)

INCIDENT_RETRY_COUNT = Counter("incident_retry_total", "Total number of incident retries", ["type"])

INCIDENT_RESOLUTION_COUNT = Counter(
    "incident_resolution_total", "Total number of incident resolutions", ["type", "status"]
)

ACTION_EXECUTED_COUNT = Counter(
    "action_executed_total", "Total number of actions executed", ["tool_name", "status"]
)

WORKER_PASS_COUNT = Counter(
    "worker_pass_total", "Total number of worker polling passes", ["status"]
)

REMEDIATION_FENCED_OUT_COUNT = Counter(
    "remediation_fenced_out_total",
    "Total number of remediation actions rejected by the Raft fencing authority",
    ["reason"],
)

# Raft metrics are labelled by node_id so scrapes from individual replicas and
# in-process clusters remain distinguishable. Gauges are refreshed by the Raft
# node as its term, role, and committed index change.
RAFT_TERM = Gauge("raft_term", "Current Raft term", ["node_id"])
RAFT_IS_LEADER = Gauge(
    "raft_is_leader", "Whether this node currently holds a leader lease", ["node_id"]
)
RAFT_COMMIT_INDEX = Gauge("raft_commit_index", "Highest committed Raft log index", ["node_id"])
RAFT_ELECTIONS_TOTAL = Counter(
    "raft_elections_total", "Raft elections started by this node", ["node_id"]
)
RAFT_SNAPSHOT_DURATION_SECONDS = Histogram(
    "raft_snapshot_duration_seconds",
    "Time spent creating or installing a Raft snapshot",
    ["node_id"],
)


def initialize_raft_metrics(node_id: str) -> None:
    """Create zero-valued counter and histogram series for a replica."""
    labels = {"node_id": node_id}
    RAFT_ELECTIONS_TOTAL.labels(**labels)
    RAFT_SNAPSHOT_DURATION_SECONDS.labels(**labels)


def update_raft_metrics(node_id: str, *, term: int, is_leader: bool, commit_index: int) -> None:
    """Publish the current Raft state for one replica."""
    labels = {"node_id": node_id}
    RAFT_TERM.labels(**labels).set(term)
    RAFT_IS_LEADER.labels(**labels).set(1 if is_leader else 0)
    RAFT_COMMIT_INDEX.labels(**labels).set(commit_index)
