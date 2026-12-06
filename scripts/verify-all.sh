#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# Restore POSIX executable bits when running from a freshly extracted ZIP archive.
chmod +x "$ROOT_DIR/arbiter/gradlew" "$ROOT_DIR"/scripts/*.sh "$ROOT_DIR"/tests/chaos/*.sh 2>/dev/null || true

echo "[1/4] Verifying repository layout..."
bash "$ROOT_DIR/scripts/verify-layout.sh"

echo "[2/4] Linting protobuf contracts..."
(cd proto && buf lint)

echo "[3/4] Running Arbiter build, spotlessCheck, and unit tests..."
(
  cd arbiter
  if [[ -x ./gradlew ]]; then
    ./gradlew spotlessCheck test --no-daemon
  else
    sh ./gradlew spotlessCheck test --no-daemon
  fi
)

echo "[4/4] Running Tollgate go vet and tests across all modules..."
(cd tollgate && go vet ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/... && \
  go test -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...)

echo "Verification suite passed."
