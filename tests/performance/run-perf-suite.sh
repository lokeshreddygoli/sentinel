#!/usr/bin/env bash
set -euo pipefail

# Reproducible Sentinel k6 & Go microbenchmark acceptance runner.
# Isolates k6 load generation onto dedicated CPUs (when nproc >= 4 and taskset is present)
# and targets container bridge IPs directly when available to avoid Docker userland proxy overhead.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

EVIDENCE_DIR="${EVIDENCE_DIR:-}"
COMPOSE_FILE="${COMPOSE_FILE:-infra/docker-compose/docker-compose.yml}"
export K6_SUMMARY_TREND_STATS="${K6_SUMMARY_TREND_STATS:-avg,min,med,max,p(90),p(95),p(99)}"

if ! command -v k6 >/dev/null 2>&1; then
  echo "ERROR: k6 is required." >&2
  exit 1
fi

for url in "http://localhost:8080/actuator/health" "http://localhost:8081/readyz" "http://localhost:8082/readyz" "http://localhost:8083/readyz"; do
  if ! curl -sf --max-time 3 "$url" >/dev/null 2>&1; then
    echo "ERROR: Sentinel endpoint not ready: $url" >&2
    exit 1
  fi
done

K6_PREFIX=()
RESTORE_CPUS=""
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  GW1_IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' sentinel-tollgate-1 2>/dev/null || true)
  GW2_IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' sentinel-tollgate-2 2>/dev/null || true)
  GW3_IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' sentinel-tollgate-3 2>/dev/null || true)
  if [[ -n "$GW1_IP" && -n "$GW2_IP" && -n "$GW3_IP" ]]; then
    export GATEWAY_URL="${GATEWAY_URL:-http://${GW1_IP}:8081}"
    export GATEWAY_URLS="${GATEWAY_URLS:-http://${GW1_IP}:8081,http://${GW2_IP}:8081,http://${GW3_IP}:8081}"
  fi
  TOTAL_CPUS=$(nproc 2>/dev/null || echo 1)
  if command -v taskset >/dev/null 2>&1 && (( TOTAL_CPUS >= 8 )); then
    HALF=$(( TOTAL_CPUS / 2 ))
    SVC_CPUS="0-$(( HALF - 1 ))"
    K6_CPUS="${HALF}-$(( TOTAL_CPUS - 1 ))"
    RESTORE_CPUS="0-$(( TOTAL_CPUS - 1 ))"
    docker update --cpuset-cpus="0-3" sentinel-tollgate-1 sentinel-upstream >/dev/null 2>&1 || true
    docker update --cpuset-cpus="4-$(( HALF - 1 ))" sentinel-postgres sentinel-arbiter sentinel-tollgate-2 sentinel-tollgate-3 sentinel-prometheus sentinel-grafana >/dev/null 2>&1 || true
    K6_PREFIX=(taskset -c "$K6_CPUS")
    echo "CPU isolation enabled: gateway+upstream=0-3, control+db=4-$(( HALF - 1 )), k6=${K6_CPUS}"
  fi
fi

cleanup() {
  if [[ -n "$RESTORE_CPUS" ]]; then
    docker update --cpuset-cpus="$RESTORE_CPUS" sentinel-postgres sentinel-arbiter sentinel-upstream sentinel-tollgate-1 sentinel-tollgate-2 sentinel-tollgate-3 sentinel-prometheus sentinel-grafana >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [[ -n "$EVIDENCE_DIR" ]]; then
  mkdir -p "$EVIDENCE_DIR"
fi

scenarios=(
  "sustained"
  "burst"
  "ramp"
  "multi-gateway-hot-tenant"
)

for sc in "${scenarios[@]}"; do
  echo "=== Running k6 scenario: ${sc}.js ==="
  summary_args=()
  if [[ -n "$EVIDENCE_DIR" ]]; then
    summary_args=(--summary-export "${EVIDENCE_DIR}/k6-${sc}-summary.json")
  fi
  "${K6_PREFIX[@]}" k6 run "${summary_args[@]}" "tests/performance/${sc}.js"
  if [[ -n "$EVIDENCE_DIR" && -f "${EVIDENCE_DIR}/k6-${sc}-summary.json" ]] && command -v jq >/dev/null 2>&1; then
    tmp_json="${EVIDENCE_DIR}/k6-${sc}-summary.json.tmp"
    jq 'if .setup_data.accessToken then .setup_data.accessToken = "[REDACTED]" else . end' \
      "${EVIDENCE_DIR}/k6-${sc}-summary.json" >"$tmp_json"
    mv "$tmp_json" "${EVIDENCE_DIR}/k6-${sc}-summary.json"
  fi
done

echo "All 4 k6 performance scenarios passed."
