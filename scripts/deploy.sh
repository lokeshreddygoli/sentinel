#!/usr/bin/env bash
set -euo pipefail
umask 077

# Controlled staged rollout with empty-host infra image preparation, candidate builds,
# immutable tag/digest protection, secret-free (--no-interpolate) snapshots, restricted ACLs,
# full enabled-service deployment (including upstream & optional sidecar), container ID
# verification, and automatic rollback to last verified release on partial failure.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-infra/docker-compose/docker-compose.yml}"
OVERRIDE_FILE="${OVERRIDE_FILE:-}"
STATE_DIR="${STATE_DIR:-.sentinel-releases}"
AUTO_ROLLBACK="${AUTO_ROLLBACK:-true}"
ENABLE_SIDECAR="${ENABLE_SIDECAR:-false}"

if [[ ",${COMPOSE_PROFILES:-}," == *",sidecar,"* ]]; then
  ENABLE_SIDECAR="true"
fi
if [[ "$ENABLE_SIDECAR" != "true" && "$ENABLE_SIDECAR" != "false" ]]; then
  echo "ERROR: ENABLE_SIDECAR must be 'true' or 'false' (got '$ENABLE_SIDECAR')." >&2
  exit 1
fi

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "BLOCKED: Docker Engine daemon is unavailable." >&2
  exit 2
fi

if [[ -z "${SENTINEL_IMAGE_TAG:-}" ]]; then
  if command -v git >/dev/null 2>&1 && git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    SENTINEL_IMAGE_TAG="sha-$(git rev-parse --short HEAD)-$(date -u +%Y%m%d%H%M%S)"
  else
    SENTINEL_IMAGE_TAG="rel-$(date -u +%Y%m%d%H%M%S)"
  fi
fi

validate_immutable_tag() {
  local tag="${1:-}"
  case "$tag" in
    ""|latest|dev|dev-local|local|main|master|edge|nightly|stable|canary|head|snapshot|test|*-dev|*-local)
      echo "ERROR: Refusing mutable image tag '$tag' (immutable version or SHA tag required)." >&2
      exit 1
      ;;
  esac
  if [[ ! "$tag" =~ ^(v?[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.-]+)?|sha-[0-9a-fA-F]{7,}(-[0-9A-Za-z._-]+)?|(rel|demo|ci)-[0-9A-Za-z._-]+)$ ]]; then
    echo "ERROR: Image tag '$tag' must be version-based (e.g. v1.0.0, rel-...) or SHA-based (e.g. sha-<commit>)." >&2
    exit 1
  fi
}

validate_immutable_image_ref() {
  local ref="${1:-}"
  if [[ "$ref" =~ @sha256:[0-9a-f]{64}$ ]]; then
    return 0
  fi
  local last_seg="${ref##*/}"
  if [[ "$last_seg" != *:* ]]; then
    echo "ERROR: Image reference '$ref' must include an immutable version/SHA tag or @sha256 digest." >&2
    exit 1
  fi
  validate_immutable_tag "${last_seg##*:}"
}

validate_immutable_tag "$SENTINEL_IMAGE_TAG"

if [[ ! -f "$COMPOSE_FILE" ]]; then
  echo "ERROR: Compose file not found: $COMPOSE_FILE" >&2
  exit 1
fi

COMPOSE_ARGS=(-f "$COMPOSE_FILE")
if [[ -n "$OVERRIDE_FILE" ]]; then
  if [[ ! -f "$OVERRIDE_FILE" ]]; then
    echo "ERROR: Override Compose file not found: $OVERRIDE_FILE" >&2
    exit 1
  fi
  COMPOSE_ARGS+=(-f "$OVERRIDE_FILE")
fi

PROFILE_ARGS=()
if [[ "$ENABLE_SIDECAR" == "true" ]]; then
  PROFILE_ARGS=(--profile sidecar)
fi

FINAL_ARBITER_IMAGE="${ARBITER_IMAGE:-sentinel-arbiter:${SENTINEL_IMAGE_TAG}}"
FINAL_GW_IMAGE="${TOLLGATE_GATEWAY_IMAGE:-sentinel-tollgate-gateway:${SENTINEL_IMAGE_TAG}}"
FINAL_SIDECAR_IMAGE="${TOLLGATE_SIDECAR_IMAGE:-sentinel-tollgate-sidecar:${SENTINEL_IMAGE_TAG}}"
FINAL_UPSTREAM_IMAGE="${UPSTREAM_IMAGE:-sentinel-upstream:${SENTINEL_IMAGE_TAG}}"
validate_immutable_image_ref "$FINAL_ARBITER_IMAGE"
validate_immutable_image_ref "$FINAL_GW_IMAGE"
validate_immutable_image_ref "$FINAL_SIDECAR_IMAGE"
validate_immutable_image_ref "$FINAL_UPSTREAM_IMAGE"

RELEASES_DIR="$STATE_DIR/releases"
mkdir -p "$STATE_DIR" "$RELEASES_DIR"
chmod 700 "$STATE_DIR" "$RELEASES_DIR"

# Build isolated candidate images first so we NEVER overwrite an existing immutable tag.
REAL_TAG="$SENTINEL_IMAGE_TAG"
CAND_SUFFIX="cand-${REAL_TAG}-$(date -u +%Y%m%d%H%M%S)-$$"
export SENTINEL_IMAGE_TAG="${CAND_SUFFIX}"
export ARBITER_IMAGE="sentinel-arbiter:${CAND_SUFFIX}"
export TOLLGATE_GATEWAY_IMAGE="sentinel-tollgate-gateway:${CAND_SUFFIX}"
export TOLLGATE_SIDECAR_IMAGE="sentinel-tollgate-sidecar:${CAND_SUFFIX}"
export UPSTREAM_IMAGE="sentinel-upstream:${CAND_SUFFIX}"

cleanup_candidates() {
  docker image rm -f "$ARBITER_IMAGE" "$TOLLGATE_GATEWAY_IMAGE" "$TOLLGATE_SIDECAR_IMAGE" "$UPSTREAM_IMAGE" >/dev/null 2>&1 || true
}

echo "Preparing pinned external infrastructure images (postgres, prometheus, grafana) before --pull never..."
if ! docker compose "${COMPOSE_ARGS[@]}" pull --policy missing postgres prometheus grafana 2>/dev/null; then
  docker compose "${COMPOSE_ARGS[@]}" pull postgres prometheus grafana
fi

echo "Building candidate release images (${CAND_SUFFIX})..."
if [[ -n "${BUILD_NETWORK:-}" ]]; then
  if ! (docker build --network="$BUILD_NETWORK" -f arbiter/Dockerfile -t "$ARBITER_IMAGE" . && \
        docker build --network="$BUILD_NETWORK" --target gateway -f tollgate/Dockerfile -t "$TOLLGATE_GATEWAY_IMAGE" tollgate && \
        docker build --network="$BUILD_NETWORK" --target sidecar -f tollgate/Dockerfile -t "$TOLLGATE_SIDECAR_IMAGE" tollgate && \
        docker build --network="$BUILD_NETWORK" --target testserver -f tollgate/Dockerfile -t "$UPSTREAM_IMAGE" tollgate); then
    cleanup_candidates
    echo "ERROR: Docker image build failed." >&2
    exit 1
  fi
else
  if ! docker compose "${COMPOSE_ARGS[@]}" --profile sidecar build arbiter upstream tollgate-1 tollgate-sidecar; then
    cleanup_candidates
    echo "ERROR: Docker image build failed." >&2
    exit 1
  fi
fi

ARBITER_IMAGE_ID=$(docker image inspect --format '{{.Id}}' "$ARBITER_IMAGE")
TOLLGATE_GATEWAY_IMAGE_ID=$(docker image inspect --format '{{.Id}}' "$TOLLGATE_GATEWAY_IMAGE")
TOLLGATE_SIDECAR_IMAGE_ID=$(docker image inspect --format '{{.Id}}' "$TOLLGATE_SIDECAR_IMAGE")
UPSTREAM_IMAGE_ID=$(docker image inspect --format '{{.Id}}' "$UPSTREAM_IMAGE")

RELEASE_RECORD="$RELEASES_DIR/${REAL_TAG}.env"
RELEASE_COMPOSE="$RELEASES_DIR/${REAL_TAG}-compose.yml"

check_immutable_match() {
  local final_ref="$1" cand_id="$2" recorded_id="$3"
  if [[ -n "$recorded_id" && "$cand_id" != "$recorded_id" ]]; then
    cleanup_candidates
    echo "ERROR: Refusing to overwrite existing immutable release tag '${REAL_TAG}' (${final_ref}): expected ${recorded_id}, built ${cand_id}." >&2
    exit 1
  fi
  if existing_id=$(docker image inspect --format '{{.Id}}' "$final_ref" 2>/dev/null); then
    if [[ "$cand_id" != "$existing_id" ]]; then
      cleanup_candidates
      echo "ERROR: Refusing to overwrite existing Docker tag ${final_ref}: existing ${existing_id} != candidate ${cand_id}." >&2
      exit 1
    fi
  fi
}

REC_ARB_ID=""
REC_GW_ID=""
REC_SC_ID=""
REC_UP_ID=""
if [[ -f "$RELEASE_RECORD" ]]; then
  REC_ARB_ID=$(grep -E '^ARBITER_IMAGE_ID=' "$RELEASE_RECORD" | head -n1 | cut -d= -f2- || true)
  REC_GW_ID=$(grep -E '^TOLLGATE_GATEWAY_IMAGE_ID=' "$RELEASE_RECORD" | head -n1 | cut -d= -f2- || true)
  REC_SC_ID=$(grep -E '^TOLLGATE_SIDECAR_IMAGE_ID=' "$RELEASE_RECORD" | head -n1 | cut -d= -f2- || true)
  REC_UP_ID=$(grep -E '^UPSTREAM_IMAGE_ID=' "$RELEASE_RECORD" | head -n1 | cut -d= -f2- || true)
fi

check_immutable_match "$FINAL_ARBITER_IMAGE" "$ARBITER_IMAGE_ID" "$REC_ARB_ID"
check_immutable_match "$FINAL_GW_IMAGE" "$TOLLGATE_GATEWAY_IMAGE_ID" "$REC_GW_ID"
check_immutable_match "$FINAL_SIDECAR_IMAGE" "$TOLLGATE_SIDECAR_IMAGE_ID" "$REC_SC_ID"
check_immutable_match "$FINAL_UPSTREAM_IMAGE" "$UPSTREAM_IMAGE_ID" "$REC_UP_ID"

docker tag "$ARBITER_IMAGE" "$FINAL_ARBITER_IMAGE"
docker tag "$TOLLGATE_GATEWAY_IMAGE" "$FINAL_GW_IMAGE"
docker tag "$TOLLGATE_SIDECAR_IMAGE" "$FINAL_SIDECAR_IMAGE"
docker tag "$UPSTREAM_IMAGE" "$FINAL_UPSTREAM_IMAGE"
cleanup_candidates

export SENTINEL_IMAGE_TAG="$REAL_TAG"
export ARBITER_IMAGE="$FINAL_ARBITER_IMAGE"
export TOLLGATE_GATEWAY_IMAGE="$FINAL_GW_IMAGE"
export TOLLGATE_SIDECAR_IMAGE="$FINAL_SIDECAR_IMAGE"
export UPSTREAM_IMAGE="$FINAL_UPSTREAM_IMAGE"

# --no-interpolate ensures resolved secret environment values are NEVER persisted to snapshots.
RENDERED_SPEC="$STATE_DIR/staging-compose.yml"
docker compose "${COMPOSE_ARGS[@]}" "${PROFILE_ARGS[@]}" config --no-interpolate >"$RENDERED_SPEC"
chmod 600 "$RENDERED_SPEC"

cat >"$STATE_DIR/staging.env" <<EOF
SENTINEL_IMAGE_TAG=${SENTINEL_IMAGE_TAG}
ARBITER_IMAGE=${ARBITER_IMAGE}
ARBITER_IMAGE_ID=${ARBITER_IMAGE_ID}
TOLLGATE_GATEWAY_IMAGE=${TOLLGATE_GATEWAY_IMAGE}
TOLLGATE_GATEWAY_IMAGE_ID=${TOLLGATE_GATEWAY_IMAGE_ID}
TOLLGATE_SIDECAR_IMAGE=${TOLLGATE_SIDECAR_IMAGE}
TOLLGATE_SIDECAR_IMAGE_ID=${TOLLGATE_SIDECAR_IMAGE_ID}
UPSTREAM_IMAGE=${UPSTREAM_IMAGE}
UPSTREAM_IMAGE_ID=${UPSTREAM_IMAGE_ID}
COMPOSE_FILE=${COMPOSE_FILE}
OVERRIDE_FILE=${OVERRIDE_FILE}
SIDECAR_ENABLED=${ENABLE_SIDECAR}
DEPLOYED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF
chmod 600 "$STATE_DIR/staging.env"

verify_endpoint() {
  local url="$1" ca_flag="${2:-}"
  local deadline=$((SECONDS + 90))
  while ((SECONDS < deadline)); do
    local code
    if [[ -n "$ca_flag" ]]; then
      code=$(curl -s --cacert "$ca_flag" -o /dev/null -w '%{http_code}' "$url" || echo "000")
    else
      code=$(curl -s -o /dev/null -w '%{http_code}' "$url" || echo "000")
    fi
    if [[ "$code" == "200" ]]; then
      echo "Verified healthy: $url (HTTP 200)"
      return 0
    fi
    sleep 1
  done
  echo "ERROR: health verification failed at $url" >&2
  return 1
}

verify_container_identity() {
  local svc="$1" expected_id="$2"
  local cid actual_id
  cid=$(docker compose "${COMPOSE_ARGS[@]}" "${PROFILE_ARGS[@]}" ps -q "$svc" | head -n1 || true)
  if [[ -z "$cid" ]]; then
    echo "ERROR: Expected running container for service '$svc' was not found." >&2
    return 1
  fi
  actual_id=$(docker inspect --format '{{.Image}}' "$cid")
  if [[ "$actual_id" != "$expected_id" ]]; then
    echo "ERROR: Running container '$svc' image mismatch: expected ${expected_id}, actual ${actual_id}." >&2
    return 1
  fi
  echo "Verified container image identity: ${svc} -> ${actual_id}"
}

handle_failure() {
  local rc=$?
  trap - ERR
  echo "Deployment failed during rollout of tag ${SENTINEL_IMAGE_TAG} (exit ${rc})." >&2
  rm -f "$STATE_DIR/staging.env" "$RENDERED_SPEC"
  if [[ "$AUTO_ROLLBACK" == "true" && -f "$STATE_DIR/current.env" ]]; then
    local last_good_tag
    last_good_tag=$(grep -E '^SENTINEL_IMAGE_TAG=' "$STATE_DIR/current.env" | head -n1 | cut -d= -f2- || true)
    if [[ -n "$last_good_tag" ]]; then
      echo "Triggering automatic rollback to last verified release '${last_good_tag}'..." >&2
      env -u ARBITER_IMAGE -u TOLLGATE_GATEWAY_IMAGE -u TOLLGATE_SIDECAR_IMAGE -u UPSTREAM_IMAGE \
        -u COMPOSE_FILE -u OVERRIDE_FILE -u ENABLE_SIDECAR -u COMPOSE_PROFILES -u SENTINEL_IMAGE_TAG \
        ROLLBACK_TAG="$last_good_tag" STATE_DIR="$STATE_DIR" bash "$SCRIPT_DIR/rollback.sh"
    fi
  fi
  exit 1
}
trap handle_failure ERR

echo "Stage 1/5: Ensuring postgres and upstream release containers are healthy..."
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 90 postgres
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 60 upstream

echo "Stage 2/5: Deploying arbiter (with Flyway migrations V1-V5)..."
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 120 arbiter

echo "Stage 3/5: Staged rolling update of gateways (tollgate-1 -> tollgate-2 -> tollgate-3) and enabled sidecar..."
for gw in tollgate-1 tollgate-2 tollgate-3; do
  echo "  Rolling $gw..."
  docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never --wait --wait-timeout 90 "$gw"
done
if [[ "$ENABLE_SIDECAR" == "true" ]]; then
  echo "  Deploying optional tollgate-sidecar..."
  docker compose "${COMPOSE_ARGS[@]}" --profile sidecar up -d --no-deps --no-build --pull never --wait --wait-timeout 90 tollgate-sidecar
else
  echo "  Removing any older tollgate-sidecar (ENABLE_SIDECAR=false)..."
  docker compose "${COMPOSE_ARGS[@]}" --profile sidecar rm -fs tollgate-sidecar >/dev/null 2>&1 || true
  docker rm -f sentinel-tollgate-sidecar >/dev/null 2>&1 || true
fi

echo "Stage 4/5: Starting pinned prometheus and grafana..."
docker compose "${COMPOSE_ARGS[@]}" up -d --no-deps --no-build --pull never prometheus grafana

echo "Stage 5/5: Verifying runtime health and running container image IDs..."
ARBITER_URL="http://localhost:8080/actuator/health"
ARBITER_CA=""
GW_CHECK_MODE="http"
if [[ -n "$OVERRIDE_FILE" && "$OVERRIDE_FILE" == *"mtls"* ]]; then
  ARBITER_URL="https://localhost:8080/actuator/health"
  ARBITER_CA="infra/certificates/generated/ca/ca.crt"
  GW_CHECK_MODE="mtls"
fi
verify_endpoint "$ARBITER_URL" "$ARBITER_CA"
docker compose "${COMPOSE_ARGS[@]}" exec -T upstream wget -qO- http://127.0.0.1:8085/healthz >/dev/null

if [[ "$GW_CHECK_MODE" == "mtls" ]]; then
  for gw in tollgate-1 tollgate-2 tollgate-3; do
    docker compose "${COMPOSE_ARGS[@]}" exec -T "$gw" /usr/local/bin/tollgate-gateway -healthcheck
    echo "Verified healthy via mTLS probe: $gw"
  done
  if [[ "$ENABLE_SIDECAR" == "true" ]]; then
    docker compose "${COMPOSE_ARGS[@]}" --profile sidecar exec -T tollgate-sidecar /usr/local/bin/tollgate-sidecar -healthcheck
    echo "Verified healthy via mTLS probe: tollgate-sidecar"
  fi
else
  verify_endpoint "http://localhost:9101/readyz"
  verify_endpoint "http://localhost:9102/readyz"
  verify_endpoint "http://localhost:9103/readyz"
  if [[ "$ENABLE_SIDECAR" == "true" ]]; then
    verify_endpoint "http://localhost:8092/readyz"
  fi
fi

verify_container_absent() {
  local svc="$1" cname="$2"
  local cid_svc cid_name
  cid_svc=$(docker compose "${COMPOSE_ARGS[@]}" --profile sidecar ps -aq "$svc" 2>/dev/null | head -n1 || true)
  cid_name=$(docker ps -aq --filter "name=^/${cname}$" 2>/dev/null | head -n1 || true)
  if [[ -n "$cid_svc" || -n "$cid_name" ]]; then
    echo "ERROR: Expected container '$svc' ($cname) to be absent when sidecar is disabled, but found existing container." >&2
    return 1
  fi
  echo "Verified container absent: ${svc} (${cname})"
}

verify_container_identity "upstream" "$UPSTREAM_IMAGE_ID"
verify_container_identity "arbiter" "$ARBITER_IMAGE_ID"
for gw in tollgate-1 tollgate-2 tollgate-3; do
  verify_container_identity "$gw" "$TOLLGATE_GATEWAY_IMAGE_ID"
done
if [[ "$ENABLE_SIDECAR" == "true" ]]; then
  verify_container_identity "tollgate-sidecar" "$TOLLGATE_SIDECAR_IMAGE_ID"
else
  verify_container_absent "tollgate-sidecar" "sentinel-tollgate-sidecar"
fi

trap - ERR

# Rotate prior known-good release ONLY after the new release has passed all Stage 5 checks.
if [[ -f "$STATE_DIR/current.env" ]]; then
  prior_tag=$(grep -E '^SENTINEL_IMAGE_TAG=' "$STATE_DIR/current.env" | head -n1 | cut -d= -f2- || true)
  if [[ "$prior_tag" != "$REAL_TAG" ]]; then
    cp -f "$STATE_DIR/current.env" "$STATE_DIR/previous.env"
    chmod 600 "$STATE_DIR/previous.env"
    if [[ -f "$STATE_DIR/current-compose.yml" ]]; then
      cp -f "$STATE_DIR/current-compose.yml" "$STATE_DIR/previous-compose.yml"
      chmod 600 "$STATE_DIR/previous-compose.yml"
    fi
  fi
fi

cp -f "$STATE_DIR/staging.env" "$RELEASE_RECORD"
cp -f "$RENDERED_SPEC" "$RELEASE_COMPOSE"
mv -f "$STATE_DIR/staging.env" "$STATE_DIR/current.env"
mv -f "$RENDERED_SPEC" "$STATE_DIR/current-compose.yml"
chmod 600 "$RELEASE_RECORD" "$RELEASE_COMPOSE" "$STATE_DIR/current.env" "$STATE_DIR/current-compose.yml"

echo "Staged deployment of immutable release ${SENTINEL_IMAGE_TAG} (arbiter=${ARBITER_IMAGE_ID}) completed."
