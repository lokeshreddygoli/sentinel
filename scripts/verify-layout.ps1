# Verifies the Sentinel monorepo directory skeleton and enforces removed-technology guardrails.
$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

$requiredPaths = @(
    "proto",
    "arbiter/common",
    "arbiter/policy-engine",
    "arbiter/lease-manager",
    "arbiter/forecast-service",
    "arbiter/rbac-abac",
    "arbiter/application",
    "tollgate/gen",
    "tollgate/gateway",
    "tollgate/sidecar",
    "tollgate/tokenbucket",
    "tollgate/gossip",
    "tollgate/testserver",
    "infra/docker-compose",
    "infra/certificates",
    "infra/monitoring",
    "tests/chaos",
    "tests/performance",
    ".github/workflows",
    "docs",
    "scripts",
    "prompts",
    ".cursor/rules/sentinel.md"
)

$forbiddenPaths = @(
    "infra/helm",
    "infra/terraform",
    "infra/k8s",
    "arbiter/kafka",
    "arbiter/redis"
)

$missing = @()
foreach ($path in $requiredPaths) {
    if (-not (Test-Path -LiteralPath $path)) {
        $missing += $path
        Write-Error "MISSING: $path"
    }
}

$forbiddenFound = @()
foreach ($path in $forbiddenPaths) {
    if (Test-Path -LiteralPath $path) {
        $forbiddenFound += $path
        Write-Error "FORBIDDEN REMOVED TECH DIRECTORY PRESENT: $path"
    }
}

if ($missing.Count -gt 0 -or $forbiddenFound.Count -gt 0) {
    Write-Error "Layout/guardrail verification failed: missing=$($missing.Count), forbidden=$($forbiddenFound.Count)."
}

Write-Host "Layout and guardrail verification passed ($($requiredPaths.Count) required paths, 0 forbidden paths)."
