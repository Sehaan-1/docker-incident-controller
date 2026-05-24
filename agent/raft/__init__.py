"""Raft consensus for the Docker Incident Controller.

Modules
-------
messages   Dataclass wire types for RequestVote / AppendEntries.
node       The Raft state machine (election, replication, commit, lease).
transport  Pluggable message bus plus the in-process implementation.
grpc       gRPC transport for proto/raft.proto (requires the ``raft`` extra).
fencing    Monotonic ``(term, log_index)`` fencing tokens.
leadership Leadership gates and remediation fences for the pipeline.
cluster    Deterministic in-process cluster harness for tests.
runtime    Environment-driven wiring for a replicated agent replica.
"""
