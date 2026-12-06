#!/usr/bin/env bash
# Verifies the Sentinel monorepo directory skeleton and enforces removed-technology guardrails.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

required_paths=(
  "proto"
  "arbiter/common"
  "arbiter/policy-engine"
  "arbiter/lease-manager"
  "arbiter/forecast-service"
  "arbiter/rbac-abac"
  "arbiter/application"
  "tollgate/gen"
  "tollgate/gateway"
  "tollgate/sidecar"
  "tollgate/tokenbucket"
  "tollgate/gossip"
  "tollgate/testserver"
  "infra/docker-compose"
  "infra/certificates"
  "infra/monitoring"
  "tests/chaos"
  "tests/performance"
  ".github/workflows"
  "docs"
  "scripts"
  "prompts"
  ".cursor/rules/sentinel.md"
)

forbidden_paths=(
  "infra/helm"
  "infra/terraform"
  "infra/k8s"
  "arbiter/kafka"
  "arbiter/redis"
)

missing=0
for path in "${required_paths[@]}"; do
  if [[ ! -e "$path" ]]; then
    echo "MISSING: $path" >&2
    missing=$((missing + 1))
  fi
done

forbidden=0
for path in "${forbidden_paths[@]}"; do
  if [[ -e "$path" ]]; then
    echo "FORBIDDEN REMOVED TECH DIRECTORY PRESENT: $path" >&2
    forbidden=$((forbidden + 1))
  fi
done

if [[ "$missing" -gt 0 || "$forbidden" -gt 0 ]]; then
  echo "Layout/guardrail verification failed: missing=${missing}, forbidden=${forbidden}." >&2
  exit 1
fi

echo "Layout and guardrail verification passed (${#required_paths[@]} required paths, 0 forbidden paths)."
