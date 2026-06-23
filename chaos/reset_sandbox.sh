#!/usr/bin/env sh
# Restore the sandbox targets to a clean, healthy baseline.
#
# The chaos scenarios deliberately break nginx's configuration and enable the
# app's crash-on-start flag.  This reverses both using the same volumes the
# agent's tools use, then waits for the sandbox to become healthy again.
set -eu

COMPOSE="${COMPOSE:-docker compose}"
PROJECT="${COMPOSE_PROJECT_NAME:-docker-incident-controller}"
NGINX_CONFIG="services/nginx/site.conf"
HEALTH_URL="${HEALTH_URL:-http://localhost:8080/health}"

if [ ! -f "$NGINX_CONFIG" ]; then
  echo "cannot find ${NGINX_CONFIG}; run this from the repository root" >&2
  exit 1
fi

# 1. Known-good nginx snippet back into the shared volume.
$COMPOSE exec -T agent-1 sh -c "cat > /nginx_conf/site.conf" < "$NGINX_CONFIG"

# 2. Clear the crash-on-start flag.
$COMPOSE exec -T agent-1 python -c \
  "import json; from pathlib import Path; Path('/runtime/flags.json').write_text(json.dumps({'crash_on_start': False}) + '\n', encoding='utf-8')"

# 3. Recreate the targets so the flag is read at startup.
$COMPOSE restart nginx >/dev/null 2>&1 || true
$COMPOSE restart app >/dev/null 2>&1 || true

echo "Reset nginx config and runtime flags; waiting for ${HEALTH_URL} …"
i=0
while [ "$i" -lt 30 ]; do
  if curl -fsS "$HEALTH_URL" >/dev/null 2>&1; then
    echo "Sandbox healthy again."
    exit 0
  fi
  i=$((i + 1))
  sleep 2
done

echo "Sandbox did not become healthy within 60s; inspect: ${COMPOSE} logs nginx app" >&2
exit 1
