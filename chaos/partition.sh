#!/usr/bin/env sh
# Split the running five-node cluster 3 vs 2 with docker network commands.
#
# The five replicas are attached to two networks:
#   * `<project>_default`      — sandbox + already-published API traffic
#   * `<project>_raft_internal` — internal-only Raft gRPC
#
# Disconnecting a container from *both* makes it unreachable for consensus
# (minority of 2 cannot elect or commit) while the published HTTP port stays
# up, so the chaos runner can still read the minority's frozen state.
#
# Usage:
#   sh chaos/partition.sh isolate --project docker-incident-controller \
#       --nodes agent-1,agent-2
#   sh chaos/partition.sh heal --project docker-incident-controller \
#       --nodes agent-1,agent-2
#
# chaos/run_suite.py --mode docker calls the equivalent helpers itself; this
# script exists for manual drills and for reproducing the report by hand.
set -eu

ACTION="${1:-}"
[ -n "$ACTION" ] || { echo "usage: $0 {isolate|heal} --project NAME --nodes agent-1,agent-2" >&2; exit 2; }
shift

PROJECT="${COMPOSE_PROJECT_NAME:-docker-incident-controller}"
NODES=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --project) PROJECT="${2:?}"; shift 2 ;;
    --nodes)   NODES="${2:?}"; shift 2 ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

[ -n "$NODES" ] || { echo "--nodes is required" >&2; exit 2; }

NETWORKS="${PROJECT}_default ${PROJECT}_raft_internal"

for node in $(printf '%s' "$NODES" | tr ',' ' '); do
  container="${PROJECT}-${node}-1"
  for network in $NETWORKS; do
    case "$ACTION" in
      isolate)
        docker network disconnect "$network" "$container" 2>/dev/null || true
        echo "isolated ${container} from ${network}"
        ;;
      heal)
        docker network connect "$network" "$container" 2>/dev/null || true
        echo "reconnected ${container} to ${network}"
        ;;
      *)
        echo "unknown action: ${ACTION}" >&2
        exit 2
        ;;
    esac
  done
done
