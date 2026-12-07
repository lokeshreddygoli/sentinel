#!/usr/bin/env bash
set -euo pipefail

ARBITER_URL="${ARBITER_URL:-http://localhost:8080}"
GATEWAY_URL="${GATEWAY_URL:-http://localhost:8081}"
GATEWAY_URLS="${GATEWAY_URLS:-}"
if [[ -z "$GATEWAY_URLS" ]]; then
  if [[ "$GATEWAY_URL" == *":8081" ]]; then
    gw_base="${GATEWAY_URL%:8081}"
    GATEWAY_URLS="${gw_base}:8081,${gw_base}:8082,${gw_base}:8083"
  else
    GATEWAY_URLS="$GATEWAY_URL"
  fi
fi
IFS=',' read -r -a GW_LIST <<<"$GATEWAY_URLS"
UPSTREAM_TARGET_URL="${UPSTREAM_TARGET_URL:-http://upstream:8085}"
ADMIN_USER="${SENTINEL_ADMIN_USERNAME:-sentinel-admin}"
ADMIN_PASS="${SENTINEL_ADMIN_PASSWORD:-dev-only-admin-secret}"
COMPOSE_FILE="${COMPOSE_FILE:-infra/docker-compose/docker-compose.yml}"
OVERRIDE_FILE="${OVERRIDE_FILE:-}"
PG_USER="${POSTGRES_USER:-sentinel}"
PG_DB="${POSTGRES_DB:-sentinel}"
CA_CERT="${CA_CERT:-infra/certificates/generated/ca/ca.crt}"

CURL_TLS_ARGS=()
if [[ "$ARBITER_URL" == https://* || "$GATEWAY_URL" == https://* ]]; then
  if [[ ! -f "$CA_CERT" ]]; then
    echo "ERROR: HTTPS vertical slice URL requested but CA certificate missing at $CA_CERT" >&2
    exit 1
  fi
  CURL_TLS_ARGS=(--cacert "$CA_CERT")
fi

json_get() {
  local expr="$1"
  python3 -c "import json,sys; d=json.load(sys.stdin); print(${expr})"
}

wait_ready() {
  local url="$1"
  local label="$2"
  local timeout_s="${3:-90}"
  local deadline=$(( $(date +%s) + timeout_s ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if curl -sf "${CURL_TLS_ARGS[@]}" --max-time 3 "$url" >/dev/null 2>&1; then
      echo "Ready: ${label} (${url})"
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: Timed out waiting for ${label} at ${url}" >&2
  return 1
}

wait_ready "${ARBITER_URL}/actuator/health" "Arbiter" 120
for gw in "${GW_LIST[@]}"; do
  wait_ready "${gw}/readyz" "Tollgate Gateway" 60
done

# Avoid starting right before a 300s aligned quota-window rollover boundary.
win_rem=$(( 300 - ($(date +%s) % 300) ))
if [ "$win_rem" -lt 20 ]; then
  sleep $(( win_rem + 1 ))
fi

suffix="$(date +%s)"
tenant_json=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
  -d "{\"name\":\"acme-${suffix}\"}" "${ARBITER_URL}/api/v1/tenants")
tenant_id=$(printf '%s' "$tenant_json" | json_get "d['id']")
test -n "$tenant_id"
echo "Created tenant: ${tenant_id}"

route_json=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
  -d "{\"name\":\"orders-api\",\"method\":\"GET\",\"pathPattern\":\"/api/v1/orders/*\",\"upstreamUrl\":\"${UPSTREAM_TARGET_URL}\",\"priority\":10,\"enabled\":true}" \
  "${ARBITER_URL}/api/v1/tenants/${tenant_id}/routes")
route_id=$(printf '%s' "$route_json" | json_get "d['id']")
test -n "$route_id"
echo "Created route: ${route_id}"

policy_json=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
  -d "{\"routeId\":\"${route_id}\",\"name\":\"strict-quota-3\",\"requestsPerSecond\":100,\"burstCapacity\":10,\"quotaLimit\":3,\"quotaWindowSeconds\":300,\"enforcementMode\":\"STRICT\",\"requestCost\":1,\"priority\":10,\"enabled\":true}" \
  "${ARBITER_URL}/api/v1/tenants/${tenant_id}/policies")
policy_id=$(printf '%s' "$policy_json" | json_get "d['id']")
test -n "$policy_id"
echo "Created policy: ${policy_id} (quotaLimit=3)"

client_json=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
  -d "{\"clientName\":\"acme-orders-client\",\"scopes\":\"api:read\"}" \
  "${ARBITER_URL}/api/v1/tenants/${tenant_id}/clients")
client_id=$(printf '%s' "$client_json" | json_get "d['client']['clientId']")
client_secret=$(printf '%s' "$client_json" | json_get "d['plainClientSecret']")

token_json=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${client_id}:${client_secret}" -X POST \
  -d "grant_type=client_credentials&scope=api:read" \
  "${ARBITER_URL}/oauth2/token")
jwt=$(printf '%s' "$token_json" | json_get "d['access_token']")
test -n "$jwt"

jwks_count=$(curl -sf "${CURL_TLS_ARGS[@]}" "${ARBITER_URL}/oauth2/jwks" | json_get "len(d['keys'])")
test "$jwks_count" -ge 1

lease_deadline=$(( $(date +%s) + 20 ))
expected_leases="${#GW_LIST[@]}"
while true; do
  lease_count=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${ADMIN_USER}:${ADMIN_PASS}" "${ARBITER_URL}/api/v1/tenants/${tenant_id}/leases" | json_get "len(d)")
  if [ "$lease_count" -ge "$expected_leases" ]; then
    break
  fi
  if [ "$(date +%s)" -ge "$lease_deadline" ]; then
    echo "ERROR: Timed out waiting for initial lease acquisition (found ${lease_count}, expected >= ${expected_leases})" >&2
    exit 1
  fi
  sleep 0.3
done

for i in 1 2 3; do
  gw_target="${GW_LIST[$(( (i - 1) % ${#GW_LIST[@]} ))]}"
  resp_file=$(mktemp)
  code=$(curl -s "${CURL_TLS_ARGS[@]}" -o "$resp_file" -w "%{http_code}" -H "Authorization: Bearer ${jwt}" "${gw_target}/api/v1/orders/${i}")
  if [ "$code" != "200" ]; then
    echo "ERROR: Request ${i} via ${gw_target} returned HTTP ${code} (expected 200): $(cat "$resp_file")" >&2
    rm -f "$resp_file"
    exit 1
  fi
  upstream_tenant=$(cat "$resp_file" | json_get "d['tenantId']")
  rm -f "$resp_file"
  test "$upstream_tenant" = "$tenant_id"
  echo "Request ${i} allowed via ${gw_target} (HTTP ${code})"
done

code4=$(curl -s "${CURL_TLS_ARGS[@]}" -o /dev/null -w "%{http_code}" -H "Authorization: Bearer ${jwt}" "${GW_LIST[0]}/api/v1/orders/4")
if [ "$code4" != "429" ]; then
  echo "ERROR: Request 4 via ${GW_LIST[0]} returned HTTP ${code4} (expected 429)" >&2
  exit 1
fi
echo "Request 4 rejected as expected via ${GW_LIST[0]} (HTTP ${code4})"

usage_deadline=$(( $(date +%s) + 15 ))
while true; do
  usage_json=$(curl -sf "${CURL_TLS_ARGS[@]}" -u "${ADMIN_USER}:${ADMIN_PASS}" "${ARBITER_URL}/api/v1/tenants/${tenant_id}/usage")
  ok_usage=$(printf '%s' "$usage_json" | json_get "sum(x['allowedCount'] for x in d) == 3 and sum(x['deniedCount'] for x in d) >= 1 and sum(x['totalCost'] for x in d) == 3")
  if [ "$ok_usage" = "True" ]; then
    echo "Verified Arbiter usage aggregates (allowed=3, denied>=1, cost=3)"
    break
  fi
  if [ "$(date +%s)" -ge "$usage_deadline" ]; then
    echo "ERROR: Usage aggregates did not match expected values: ${usage_json}" >&2
    exit 1
  fi
  sleep 0.3
done

# Strict PostgreSQL quota_windows conservation verification (failures or missing rows MUST fail verification)
if [[ ! -f "$COMPOSE_FILE" ]]; then
  echo "ERROR: Compose file not found for database verification: $COMPOSE_FILE" >&2
  exit 1
fi
if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "ERROR: Docker Engine is required to verify PostgreSQL quota_windows invariants." >&2
  exit 1
fi

if ! pg_rows=$(docker compose -f "$COMPOSE_FILE" exec -T postgres \
  psql -v ON_ERROR_STOP=1 -U "$PG_USER" -d "$PG_DB" -tAc \
  "SELECT available_pool, active_leased, settled_consumed, uncertain_expired, authorized_budget FROM quota_windows WHERE tenant_id = '${tenant_id}' ORDER BY window_start;"); then
  echo "ERROR: PostgreSQL quota_windows query failed." >&2
  exit 1
fi

pg_rows_clean=$(printf '%s\n' "$pg_rows" | tr -d '\r' | sed '/^[[:space:]]*$/d')
if [[ -z "$pg_rows_clean" ]]; then
  echo "ERROR: Missing quota_windows record for tenant ${tenant_id}." >&2
  exit 1
fi

row_count=0
while IFS='|' read -r avail active settled uncertain budget; do
  if [[ -z "$avail" || -z "$active" || -z "$settled" || -z "$uncertain" || -z "$budget" ]]; then
    echo "ERROR: Malformed quota_windows row: '${avail}|${active}|${settled}|${uncertain}|${budget}'" >&2
    exit 1
  fi
  sum=$(( avail + active + settled + uncertain ))
  if [[ "$sum" -ne "$budget" ]]; then
    echo "ERROR: PostgreSQL quota conservation mismatch: ${avail}+${active}+${settled}+${uncertain}=${sum} != ${budget}" >&2
    exit 1
  fi
  if [[ "$budget" -ne 3 ]]; then
    echo "ERROR: Expected authorized_budget=3 for strict policy, got ${budget}" >&2
    exit 1
  fi
  row_count=$(( row_count + 1 ))
  echo "PostgreSQL quota_windows conservation verified: (${avail}+${active}+${settled}+${uncertain} == ${budget})"
done <<<"$pg_rows_clean"

if [[ "$row_count" -lt 1 ]]; then
  echo "ERROR: Expected at least 1 quota_windows row, found ${row_count}." >&2
  exit 1
fi

echo "Vertical slice verification succeeded."
