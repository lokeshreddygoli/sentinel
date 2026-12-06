#!/usr/bin/env bash
set -euo pipefail
umask 077

# Restores a verified immutable Sentinel release (all enabled services including upstream and
# optional sidecar) after validating recorded SHA-256 digests and compatible configuration snapshots.
STATE_DIR="${STATE_DIR:-.sentinel-releases}"
ROLLBACK_TAG="${ROLLBACK_TAG:-}"
CALLER_COMPOSE_FILE="${COMPOSE_FILE:-}"
CALLER_OVERRIDE_FILE="${OVERRIDE_FILE:-}"
COMPOSE_FILE="infra/docker-compose/docker-compose.yml"
OVERRIDE_FILE=""

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "BLOCKED: Docker Engine daemon is unavailable." >&2
  exit 2
fi

if [[ -d "$STATE_DIR" ]]; then
  chmod 700 "$STATE_DIR"
fi

SNAPSHOT_FILE=""
ARBITER_IMAGE_ID=""
TOLLGATE_GATEWAY_IMAGE_ID=""
TOLLGATE_SIDECAR_IMAGE_ID=""
UPSTREAM_IMAGE_ID=""
SIDECAR_ENABLED="false"

validate_immutable_tag() {
  local tag="${1:-}"
  case "$tag" in
    ""|latest|dev|dev-local|local|main|master|edge|nightly|stable|canary|head|snapshot|test|*-dev|*-local)
      echo "ERROR: Refusing mutable rollback tag '$tag'." >&2
      exit 1
      ;;
  esac
  if [[ ! "$tag" =~ ^(v?[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.-]+)?|sha-[0-9a-fA-F]{7,}(-[0-9A-Za-z._-]+)?|(rel|demo|ci)-[0-9A-Za-z._-]+)$ ]]; then
    echo "ERROR: Rollback tag '$tag' must be version-based or SHA-based." >&2
    exit 1
  fi
}

if [[ -n "$ROLLBACK_TAG" ]]; then
  validate_immutable_tag "$ROLLBACK_TAG"
  RELEASE_RECORD="$STATE_DIR/releases/${ROLLBACK_TAG}.env"
  if [[ ! -f "$RELEASE_RECORD" ]]; then
    echo "ERROR: Unknown rollback target '${ROLLBACK_TAG}': verified release record not found at ${RELEASE_RECORD}." >&2
    exit 1
  fi
  # shellcheck disable=SC1090
  source "$RELEASE_RECORD"
  if [[ "$SENTINEL_IMAGE_TAG" != "$ROLLBACK_TAG" ]]; then
    echo "ERROR: Corrupted release record ${RELEASE_RECORD}: tag mismatch (${SENTINEL_IMAGE_TAG} != ${ROLLBACK_TAG})." >&2
    exit 1
  fi
  if [[ -f "$STATE_DIR/releases/${ROLLBACK_TAG}-compose.yml" ]]; then
    SNAPSHOT_FILE="$STATE_DIR/releases/${ROLLBACK_TAG}-compose.yml"
  fi
  echo "Restoring verified immutable release '${SENTINEL_IMAGE_TAG}'..."
elif [[ -f "$STATE_DIR/previous.env" ]]; then
  # shellcheck disable=SC1090
  source "$STATE_DIR/previous.env"
  if [[ -f "$STATE_DIR/releases/${SENTINEL_IMAGE_TAG}-compose.yml" ]]; then
    SNAPSHOT_FILE="$STATE_DIR/releases/${SENTINEL_IMAGE_TAG}-compose.yml"
  elif [[ -f "$STATE_DIR/previous-compose.yml" ]]; then
    SNAPSHOT_FILE="$STATE_DIR/previous-compose.yml"
  fi
  echo "Restoring previous verified release '${SENTINEL_IMAGE_TAG}' from ${STATE_DIR}/previous.env..."
else
  echo "ERROR: No previous verified release recorded in ${STATE_DIR}/previous.env and no ROLLBACK_TAG specified." >&2
  exit 1
fi

validate_immutable_tag "${SENTINEL_IMAGE_TAG:-}"

# Validate caller Compose overrides against the release metadata so snapshots stay compatible.
if [[ -n "$CALLER_COMPOSE_FILE" && "$CALLER_COMPOSE_FILE" != "${COMPOSE_FILE:-}" ]]; then
  echo "ERROR: Requested COMPOSE_FILE '${CALLER_COMPOSE_FILE}' is incompatible with recorded release compose '${COMPOSE_FILE}'." >&2
  exit 1
fi
if [[ -n "$CALLER_OVERRIDE_FILE" && "$CALLER_OVERRIDE_FILE" != "${OVERRIDE_FILE:-}" ]]; then
  echo "ERROR: Requested OVERRIDE_FILE '${CALLER_OVERRIDE_FILE}' is incompatible with recorded release override '${OVERRIDE_FILE:-none}'." >&2
  exit 1
fi

export SENTINEL_IMAGE_TAG ARBITER_IMAGE TOLLGATE_GATEWAY_IMAGE TOLLGATE_SIDECAR_IMAGE UPSTREAM_IMAGE

COMPOSE_ARGS=()
if [[ -n "$SNAPSHOT_FILE" && -f "$SNAPSHOT_FILE" ]]; then
  COMPOSE_ARGS=(-f "$SNAPSHOT_FILE")
else
  if [[ ! -f "$COMPOSE_FILE" ]]; then
    echo "ERROR: Compose file missing for rollback: $COMPOSE_FILE" >&2
    exit 1
  fi
  COMPOSE_ARGS=(-f "$COMPOSE_FILE")
  if [[ -n "${OVERRIDE_FILE:-}" ]]; then
    if [[ ! -f "$OVERRIDE_FILE" ]]; then
      echo "ERROR: Override compose file missing for rollback: $OVERRIDE_FILE" >&2
      exit 1
    fi
    COMPOSE_ARGS+=(-f "$OVERRIDE_FILE")
  fi
fi

PROFILE_ARGS=()
if [[ "${SIDECAR_ENABLED:-false}" == "true" ]]; then
  PROFILE_ARGS=(--profile sidecar)
fi

verify_immutable_image() {
  local img="${1:-}" expected_id="${2:-}" label="$3"
  local actual_id
  if [[ -z "$img" || -z "$expected_id" || "$expected_id" != sha256:* ]]; then
    echo "ERROR: Missing or unverified digest metadata for ${label} (img='${img}', expected_id='${expected_id}')." >&2
    exit 1
  fi
  if ! actual_id=$(docker image inspect --format '{{.Id}}' "$img" 2>/dev/null); then
    echo "ERROR: Immutable rollback image $img missing locally (rollback never rebuilds or pulls mutable tags)." >&2
    exit 1
  fi
  if [[ "$actual_id" != "$expected_id" ]]; then
    echo "ERROR: Digest mismatch for rollback image $img (expected $expected_id, found $actual_id)." >&2
    exit 1
  fi
}

verify_immutable_image "${ARBITER_IMAGE:-}" "${ARBITER_IMAGE_ID:-}" "arbiter"
verify_immutable_image "${TOLLGATE_GATEWAY_IMAGE:-}" "${TOLLGATE_GATEWAY_IMAGE_ID:-}" "tollgate-gateway"
verify_immutable_image "${TOLLGATE_SIDECAR_IMAGE:-}" "${TOLLGATE_SIDECAR_IMAGE_ID:-}" "tollgate-sidecar"
verify_immutable_image "${UPSTREAM_IMAGE:-}" "${UPSTREAM_IMAGE_ID:-}" "upstream"

echo "Ensuring postgres and restoring upstream..."
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 90 postgres
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 60 upstream

echo "Rolling back arbiter..."
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 120 arbiter

echo "Rolling back gateways sequentially (tollgate-1 -> tollgate-2 -> tollgate-3)..."
for gw in tollgate-1 tollgate-2 tollgate-3; do
  docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 90 "$gw"
done

if [[ "${SIDECAR_ENABLED:-false}" == "true" ]]; then
  echo "Rolling back enabled tollgate-sidecar..."
  docker compose "${COMPOSE_ARGS[@]}" --profile sidecar up -d --no-deps --no-build --pull never --wait --wait-timeout 90 tollgate-sidecar
else
  # Remove sidecar container if a newer release enabled it and the target release did not.
  docker compose "${COMPOSE_ARGS[@]}" --profile sidecar rm -fs tollgate-sidecar >/dev/null 2>&1 || true
  docker rm -f sentinel-tollgate-sidecar >/dev/null 2>&1 || true
fi

docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never prometheus grafana

verify_endpoint() {
  local url="$1" ca_flag="${2:-}"
  local deadline=$((SECONDS + 60))
  while ((SECONDS < deadline)); do
    local code
    if [[ -n "$ca_flag" ]]; then
      code=$(curl -s --cacert "$ca_flag" -o /dev/null -w '%{http_code}' "$url" || echo "000")
    else
      code=$(curl -s -o /dev/null -w '%{http_code}' "$url" || echo "000")
    fi
    if [[ "$code" == "200" ]]; then
      echo "Post-rollback healthy: $url (HTTP 200)"
      return 0
    fi
    sleep 1
  done
  echo "ERROR: post-rollback health check failed at $url" >&2
  exit 1
}

verify_container_identity() {
  local svc="$1" expected_id="$2"
  local cid actual_id
  cid=$(docker compose "${COMPOSE_ARGS[@]}" "${PROFILE_ARGS[@]}" ps -q "$svc" | head -n1 || true)
  if [[ -z "$cid" ]]; then
    echo "ERROR: Expected running container for rolled-back service '$svc' not found." >&2
    exit 1
  fi
  actual_id=$(docker inspect --format '{{.Image}}' "$cid")
  if [[ "$actual_id" != "$expected_id" ]]; then
    echo "ERROR: Post-rollback container '$svc' image mismatch: expected ${expected_id}, actual ${actual_id}." >&2
    exit 1
  fi
  echo "Verified rolled-back container image identity: ${svc} -> ${actual_id}"
}

ARBITER_URL="http://localhost:8080/actuator/health"
ARBITER_CA=""
GW_CHECK_MODE="http"
if [[ -n "${OVERRIDE_FILE:-}" && "${OVERRIDE_FILE}" == *"mtls"* ]]; then
  ARBITER_URL="https://localhost:8080/actuator/health"
  ARBITER_CA="infra/certificates/generated/ca/ca.crt"
  GW_CHECK_MODE="mtls"
fi
verify_endpoint "$ARBITER_URL" "$ARBITER_CA"
docker compose "${COMPOSE_ARGS[@]}" exec -T upstream wget -qO- http://127.0.0.1:8085/healthz >/dev/null

if [[ "$GW_CHECK_MODE" == "mtls" ]]; then
  for gw in tollgate-1 tollgate-2 tollgate-3; do
    docker compose "${COMPOSE_ARGS[@]}" exec -T "$gw" /usr/local/bin/tollgate-gateway -healthcheck
    echo "Post-rollback healthy via mTLS probe: $gw"
  done
  if [[ "${SIDECAR_ENABLED:-false}" == "true" ]]; then
    docker compose "${COMPOSE_ARGS[@]}" --profile sidecar exec -T tollgate-sidecar /usr/local/bin/tollgate-sidecar -healthcheck
    echo "Post-rollback healthy via mTLS probe: tollgate-sidecar"
  fi
else
  verify_endpoint "http://localhost:9101/readyz"
  verify_endpoint "http://localhost:9102/readyz"
  verify_endpoint "http://localhost:9103/readyz"
  if [[ "${SIDECAR_ENABLED:-false}" == "true" ]]; then
    verify_endpoint "http://localhost:8092/readyz"
  fi
fi

verify_container_absent() {
  local svc="$1" cname="$2"
  local cid_svc cid_name
  cid_svc=$(docker compose "${COMPOSE_ARGS[@]}" --profile sidecar ps -aq "$svc" 2>/dev/null | head -n1 || true)
  cid_name=$(docker ps -aq --filter "name=^/${cname}$" 2>/dev/null | head -n1 || true)
  if [[ -n "$cid_svc" || -n "$cid_name" ]]; then
    echo "ERROR: Expected rolled-back container '$svc' ($cname) to be absent when sidecar is disabled." >&2
    exit 1
  fi
  echo "Verified rolled-back container absent: ${svc} (${cname})"
}

verify_container_identity "upstream" "$UPSTREAM_IMAGE_ID"
verify_container_identity "arbiter" "$ARBITER_IMAGE_ID"
for gw in tollgate-1 tollgate-2 tollgate-3; do
  verify_container_identity "$gw" "$TOLLGATE_GATEWAY_IMAGE_ID"
done
if [[ "${SIDECAR_ENABLED:-false}" == "true" ]]; then
  verify_container_identity "tollgate-sidecar" "$TOLLGATE_SIDECAR_IMAGE_ID"
else
  verify_container_absent "tollgate-sidecar" "sentinel-tollgate-sidecar"
fi

if [[ -f "$STATE_DIR/releases/${SENTINEL_IMAGE_TAG}.env" ]]; then
  cp -f "$STATE_DIR/releases/${SENTINEL_IMAGE_TAG}.env" "$STATE_DIR/current.env"
  chmod 600 "$STATE_DIR/current.env"
elif [[ -f "$STATE_DIR/previous.env" ]]; then
  cp -f "$STATE_DIR/previous.env" "$STATE_DIR/current.env"
  chmod 600 "$STATE_DIR/current.env"
fi

if [[ -n "$SNAPSHOT_FILE" && -f "$SNAPSHOT_FILE" ]]; then
  if [[ "$SNAPSHOT_FILE" != "$STATE_DIR/current-compose.yml" ]]; then
    cp -f "$SNAPSHOT_FILE" "$STATE_DIR/current-compose.yml"
  fi
  chmod 600 "$STATE_DIR/current-compose.yml"
fi

echo "Rollback to release ${SENTINEL_IMAGE_TAG} verified and completed."
