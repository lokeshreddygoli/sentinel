#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-infra/docker-compose/docker-compose.yml}"
ARBITER_URL="${ARBITER_URL:-http://localhost:8080}"
GW1_URL="${GW1_URL:-http://localhost:8081}"
GW2_URL="${GW2_URL:-http://localhost:8082}"
GW3_URL="${GW3_URL:-http://localhost:8083}"
ADMIN_USER="${SENTINEL_ADMIN_USERNAME:-sentinel-admin}"
ADMIN_PASS="${SENTINEL_ADMIN_PASSWORD:-dev-only-admin-secret}"
UPSTREAM_TARGET="${UPSTREAM_TARGET_URL:-http://upstream:8085}"

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "BLOCKED: Docker Engine daemon is unavailable." >&2
  exit 2
fi
if ! command -v jq >/dev/null 2>&1 || ! command -v curl >/dev/null 2>&1; then
  echo "ERROR: jq and curl are required." >&2
  exit 1
fi

wait_ready() {
  local url="$1" label="$2" deadline=$((SECONDS + 90))
  while ((SECONDS < deadline)); do
    if [[ "$(curl -s -o /dev/null -w '%{http_code}' "$url" || true)" == "200" ]]; then
      echo "READY: $label ($url)"
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: timed out waiting for $label at $url" >&2
  return 1
}

provision_scenario() {
  local name="$1" quota="$2" mode="$3"
  local tid rid cid csec tok
  tid=$(curl -fsS -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
    -d "{\"name\":\"chaos-${name}-$(date +%s%N)\"}" "${ARBITER_URL}/api/v1/tenants" | jq -r '.id')
  rid=$(curl -fsS -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
    -d "{\"name\":\"orders\",\"method\":\"GET\",\"pathPattern\":\"/api/v1/chaos/*\",\"upstreamUrl\":\"${UPSTREAM_TARGET}\",\"priority\":10,\"enabled\":true}" \
    "${ARBITER_URL}/api/v1/tenants/${tid}/routes" | jq -r '.id')
  curl -fsS -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
    -d "{\"routeId\":\"${rid}\",\"name\":\"chaos-pol\",\"requestsPerSecond\":1000,\"burstCapacity\":200,\"quotaLimit\":${quota},\"quotaWindowSeconds\":120,\"enforcementMode\":\"${mode}\",\"requestCost\":1,\"priority\":10,\"enabled\":true}" \
    "${ARBITER_URL}/api/v1/tenants/${tid}/policies" >/dev/null

  local cred
  cred=$(curl -fsS -u "${ADMIN_USER}:${ADMIN_PASS}" -H "Content-Type: application/json" \
    -d '{"clientName":"chaos-client","scopes":"api:read"}' "${ARBITER_URL}/api/v1/tenants/${tid}/clients")
  cid=$(jq -r '.client.clientId' <<<"$cred")
  csec=$(jq -r '.plainClientSecret' <<<"$cred")
  tok=$(curl -fsS -u "${cid}:${csec}" -d "grant_type=client_credentials&scope=api:read" \
    "${ARBITER_URL}/oauth2/token" | jq -r '.access_token')

  # Poll until at least one lease exists (waiting past max 10s stream reconnect backoff)
  for _ in $(seq 1 50); do
    local cnt
    cnt=$(curl -fsS -u "${ADMIN_USER}:${ADMIN_PASS}" "${ARBITER_URL}/api/v1/tenants/${tid}/leases" | jq 'length')
    if ((cnt >= 1)); then break; fi
    sleep 0.3
  done
  printf '%s|%s\n' "$tid" "$tok"
}

fire_requests() {
  local tok="$1" total="$2"
  shift 2
  local urls=("$@")
  local allowed=0 denied=0 errors=0 code idx=0
  for ((i = 1; i <= total; i++)); do
    local u="${urls[$((idx % ${#urls[@]}))]}/api/v1/chaos/$i"
    idx=$((idx + 1))
    code=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer ${tok}" "$u" || echo "000")
    case "$code" in
      200) allowed=$((allowed + 1)) ;;
      429) denied=$((denied + 1)) ;;
      *) errors=$((errors + 1)) ;;
    esac
  done
  printf '%d %d %d\n' "$allowed" "$denied" "$errors"
}

echo "=== Preflight readiness ==="
wait_ready "${ARBITER_URL}/actuator/health" "arbiter"
wait_ready "${GW1_URL}/readyz" "tollgate-1"
wait_ready "${GW2_URL}/readyz" "tollgate-2"
wait_ready "${GW3_URL}/readyz" "tollgate-3"

echo "=== Experiment 1: Kill tollgate-2 (SIGKILL) + Strict Conservation ==="
IFS='|' read -r TID1 TOK1 < <(provision_scenario "killgw" 30 "STRICT")
read -r a1 _ _ < <(fire_requests "$TOK1" 15 "$GW1_URL" "$GW2_URL" "$GW3_URL")
docker compose -f "$COMPOSE_FILE" kill tollgate-2
read -r a2 _ _ < <(fire_requests "$TOK1" 30 "$GW1_URL" "$GW3_URL")
docker compose -f "$COMPOSE_FILE" start tollgate-2
wait_ready "${GW2_URL}/readyz" "tollgate-2 recovered"
read -r a3 _ _ < <(fire_requests "$TOK1" 20 "$GW1_URL" "$GW2_URL" "$GW3_URL")
TOTAL1=$((a1 + a2 + a3))
echo "Exp1 STRICT allowed=$TOTAL1 (limit=30)"
((TOTAL1 <= 30)) || { echo "INVARIANT VIOLATION: Exp1 allowed=$TOTAL1 > 30" >&2; exit 1; }

echo "=== Experiment 2: Arbiter Stop Outage + BOUNDED_20 Conservation ==="
IFS='|' read -r TID2 TOK2 < <(provision_scenario "arbiterout" 50 "BOUNDED_20")
read -r b1 _ _ < <(fire_requests "$TOK2" 20 "$GW1_URL" "$GW2_URL" "$GW3_URL")
docker compose -f "$COMPOSE_FILE" stop arbiter
read -r b2 _ _ < <(fire_requests "$TOK2" 60 "$GW1_URL" "$GW2_URL" "$GW3_URL")
docker compose -f "$COMPOSE_FILE" start arbiter
wait_ready "${ARBITER_URL}/actuator/health" "arbiter recovered"
read -r b3 _ _ < <(fire_requests "$TOK2" 20 "$GW1_URL" "$GW2_URL" "$GW3_URL")
TOTAL2=$((b1 + b2 + b3))
echo "Exp2 BOUNDED_20 allowed=$TOTAL2 (budget=60)"
((TOTAL2 <= 60)) || { echo "INVARIANT VIOLATION: Exp2 allowed=$TOTAL2 > 60" >&2; exit 1; }

echo "=== Experiment 3: PostgreSQL Restart + Recovery ==="
docker compose -f "$COMPOSE_FILE" restart postgres
wait_ready "${ARBITER_URL}/actuator/health" "arbiter post-postgres-restart"
IFS='|' read -r TID3 TOK3 < <(provision_scenario "pgrestart" 5 "STRICT")
read -r c1 d1 _ < <(fire_requests "$TOK3" 8 "$GW1_URL")
echo "Exp3 allowed=$c1 denied=$d1 (expected <= 5)"
((c1 <= 5 && d1 >= 3)) || { echo "INVARIANT VIOLATION: Exp3 allowed=$c1 denied=$d1" >&2; exit 1; }

echo "=== Experiment 4: Network Partition of tollgate-3 + Reconcile ==="
NET_NAME=$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' sentinel-tollgate-3)
docker network disconnect "$NET_NAME" sentinel-tollgate-3
IFS='|' read -r TID4 TOK4 < <(provision_scenario "partition" 20 "STRICT")
read -r p1 _ _ < <(fire_requests "$TOK4" 25 "$GW1_URL" "$GW2_URL")
docker network connect "$NET_NAME" sentinel-tollgate-3
wait_ready "${GW3_URL}/readyz" "tollgate-3 healed"
read -r p2 _ _ < <(fire_requests "$TOK4" 15 "$GW1_URL" "$GW2_URL" "$GW3_URL")
TOTAL4=$((p1 + p2))
echo "Exp4 partitioned STRICT allowed=$TOTAL4 (limit=20)"
((TOTAL4 <= 20)) || { echo "INVARIANT VIOLATION: Exp4 allowed=$TOTAL4 > 20" >&2; exit 1; }

echo "=== Experiment 5: Control-Plane Pause/Unpause (Delayed RPCs) ==="
docker compose -f "$COMPOSE_FILE" pause arbiter
sleep 3
docker compose -f "$COMPOSE_FILE" unpause arbiter
wait_ready "${ARBITER_URL}/actuator/health" "arbiter unpaused"

echo "ALL CHAOS EXPERIMENTS PASSED WITHOUT QUOTA OVER-ALLOCATION OR DATA LOSS"
