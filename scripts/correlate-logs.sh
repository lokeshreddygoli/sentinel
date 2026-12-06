#!/usr/bin/env bash
set -euo pipefail

# Correlate structured JSON logs across Sentinel Arbiter and Tollgate services
# by request_id, trace_id, tenant_id, or gateway_id.
QUERY="${1:-}"
COMPOSE_FILE="${COMPOSE_FILE:-infra/docker-compose/docker-compose.yml}"
SINCE="${SINCE:-15m}"

if [[ -z "$QUERY" ]]; then
  echo "Usage: $0 <trace_id|request_id|tenant_id|gateway_id>" >&2
  exit 1
fi

SERVICES=(arbiter tollgate-1 tollgate-2 tollgate-3)

echo "Searching Compose logs (since=${SINCE}) for '${QUERY}'..."
docker compose -f "$COMPOSE_FILE" logs --since "$SINCE" --no-color "${SERVICES[@]}" 2>/dev/null \
  | grep -F "$QUERY" \
  | sed -E 's/^[^|]+\|[[:space:]]*//' \
  || echo "No matching log entries found."
