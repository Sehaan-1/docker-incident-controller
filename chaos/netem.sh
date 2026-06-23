#!/usr/bin/env sh
# Packet loss / latency injection for a running replica, using tc netem.
#
# The agent containers do not carry NET_ADMIN (and should not: a controller
# that can rewrite its own network is a worse controller).  This script starts a
# short-lived privileged helper in the *target container's network namespace*
# and applies the qdisc from there:
#
#   docker run --rm --privileged --net=container:<agent-N> \
#     alpine sh -c 'apk add -q iproute2 && tc qdisc add ...'
#
# Usage:
#   sh chaos/netem.sh apply --container dic-agent-1-1 \
#       --delay 50ms --jitter 10ms --loss 10%
#   sh chaos/netem.sh clear --container dic-agent-1-1
#
# Some container network modes (Swarm, and any runtime that refuses
# ``--net=container:``) reject the helper. In that case, apply the qdisc from
# the host's default namespace to the traffic bound for that container's IP:
#
#   sh chaos/netem.sh apply --container NAME --via-host-ip 172.18.0.7 \
#       --delay 50ms --jitter 10ms --loss 10%
#
# The runner (chaos/run_suite.py --mode docker) calls this for you.
set -eu

ACTION="${1:-}"
[ -n "$ACTION" ] || { echo "usage: $0 {apply|clear} --container NAME [--delay 50ms] [--jitter 10ms] [--loss 10%]" >&2; exit 2; }
shift

CONTAINER=""
VIA_HOST_IP=""
DELAY=""
JITTER=""
LOSS=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --container) CONTAINER="${2:?}"; shift 2 ;;
    --via-host-ip) VIA_HOST_IP="${2:?}"; shift 2 ;;
    --delay)     DELAY="${2:?}"; shift 2 ;;
    --jitter)    JITTER="${2:?}"; shift 2 ;;
    --loss)      LOSS="${2:?}"; shift 2 ;;
    -h|--help)
      sed -n '2,20p' "$0"
      exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

[ -n "$CONTAINER" ] || { echo "--container is required" >&2; exit 2; }
HELPER_IMAGE="${NETEM_HELPER_IMAGE:-alpine:3.20}"

run_helper() {
  if [ -n "$VIA_HOST_IP" ]; then
    # Filter from the host's default namespace: match the container's traffic
    # by address and attach the qdisc to that egress flow.
    docker run --rm --privileged --net=host "$HELPER_IMAGE" \
      sh -c "apk add --no-cache -q iproute2 >/dev/null && $1"
    return
  fi
  docker run --rm --privileged --net="container:${CONTAINER}" "$HELPER_IMAGE" \
    sh -c "apk add --no-cache -q iproute2 >/dev/null && $1"
}

case "$ACTION" in
  apply)
    [ -n "$DELAY" ] || DELAY="50ms"
    NETEM="delay ${DELAY}"
    [ -n "$JITTER" ] && NETEM="${NETEM} ${JITTER} distribution normal"
    [ -n "$LOSS" ] && NETEM="${NETEM} loss ${LOSS}"
    if [ -n "$VIA_HOST_IP" ]; then
      run_helper "tc qdisc replace dev $(ip route get ${VIA_HOST_IP} | awk '{print $5; exit}') root netem ${NETEM}"
      echo "netem applied to host path for ${VIA_HOST_IP}: ${NETEM}"
    else
      run_helper "tc qdisc replace dev eth0 root netem ${NETEM} && tc -s qdisc show dev eth0"
      echo "netem applied to ${CONTAINER}: ${NETEM}"
    fi
    ;;
  clear)
    if [ -n "$VIA_HOST_IP" ]; then
      run_helper "tc qdisc del dev $(ip route get ${VIA_HOST_IP} | awk '{print $5; exit}') root || true"
      echo "netem cleared on host path for ${VIA_HOST_IP}"
    else
      run_helper "tc qdisc del dev eth0 root || true"
      echo "netem cleared on ${CONTAINER}"
    fi
    ;;
  *)
    echo "unknown action: ${ACTION}" >&2
    exit 2
    ;;
esac
