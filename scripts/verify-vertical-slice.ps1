# Verifies the Sentinel vertical slice end-to-end against a running local stack
# using bounded readiness polling, JSON parsing, strict HTTP 200/429 assertions,
# Arbiter REST usage/lease/audit assertions, and optional PostgreSQL + restart checks.
$ErrorActionPreference = "Stop"

$ArbiterUrl = if ($env:ARBITER_URL) { $env:ARBITER_URL } else { "http://localhost:8080" }
$GatewayUrl = if ($env:GATEWAY_URL) { $env:GATEWAY_URL } else { "http://localhost:8081" }
$GatewayUrls = if ($env:GATEWAY_URLS) {
    @($env:GATEWAY_URLS -split "," | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne "" })
} elseif ($GatewayUrl -match ':8081$') {
    $gwBase = $GatewayUrl -replace ':8081$', ''
    @("${gwBase}:8081", "${gwBase}:8082", "${gwBase}:8083")
} else {
    @($GatewayUrl)
}
$UpstreamUrl = if ($env:UPSTREAM_TARGET_URL) { $env:UPSTREAM_TARGET_URL } else { "http://upstream:8085" }
$AdminUser = if ($env:SENTINEL_ADMIN_USERNAME) { $env:SENTINEL_ADMIN_USERNAME } else { "sentinel-admin" }
$AdminPass = if ($env:SENTINEL_ADMIN_PASSWORD) { $env:SENTINEL_ADMIN_PASSWORD } else { "dev-only-admin-secret" }
$ComposeFile = if ($env:COMPOSE_FILE) { $env:COMPOSE_FILE } else { "infra/docker-compose/docker-compose.yml" }

function Wait-HttpReady {
    param([string]$Url, [string]$Label, [int]$TimeoutSeconds = 90)
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-WebRequest -Method Get -Uri $Url -UseBasicParsing -TimeoutSec 3
            if ($resp.StatusCode -eq 200) {
                Write-Host "Ready: $Label ($Url)"
                return
            }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
    throw "Timed out waiting for $Label readiness at $Url"
}

Wait-HttpReady -Url "$ArbiterUrl/actuator/health" -Label "Arbiter" -TimeoutSeconds 120
foreach ($gw in $GatewayUrls) {
    Wait-HttpReady -Url "$gw/readyz" -Label "Tollgate Gateway" -TimeoutSeconds 60
}

$winRem = 300 - ([DateTimeOffset]::UtcNow.ToUnixTimeSeconds() % 300)
if ($winRem -lt 20) {
    Start-Sleep -Seconds ($winRem + 1)
}

$basicAuth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${AdminUser}:${AdminPass}"))
$adminHeaders = @{ Authorization = "Basic $basicAuth"; "Content-Type" = "application/json" }

$suffix = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$tenant = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants" -Headers $adminHeaders -Body (@{ name = "acme-$suffix" } | ConvertTo-Json)
$tenantId = $tenant.id
if (-not $tenantId) { throw "Tenant ID missing from Arbiter response" }
Write-Host "Created tenant: $tenantId"

$route = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants/$tenantId/routes" -Headers $adminHeaders -Body (@{
    name = "orders-api"
    method = "GET"
    pathPattern = "/api/v1/orders/*"
    upstreamUrl = $UpstreamUrl
    priority = 10
    enabled = $true
} | ConvertTo-Json)
if (-not $route.id) { throw "Route ID missing from Arbiter response" }
Write-Host "Created route: $($route.id)"

$policy = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants/$tenantId/policies" -Headers $adminHeaders -Body (@{
    routeId = $route.id
    name = "strict-quota-3"
    requestsPerSecond = 100
    burstCapacity = 10
    quotaLimit = 3
    quotaWindowSeconds = 300
    enforcementMode = "STRICT"
    requestCost = 1
    priority = 10
    enabled = $true
} | ConvertTo-Json)
if (-not $policy.id -or $policy.quotaLimit -ne 3) { throw "Unexpected policy response" }
Write-Host "Created policy: $($policy.id) (quotaLimit=3)"

$prov = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants/$tenantId/clients" -Headers $adminHeaders -Body (@{
    clientName = "acme-orders-client"
    scopes = "api:read"
} | ConvertTo-Json)
$clientId = $prov.client.clientId
$clientSecret = $prov.plainClientSecret
if (-not $clientId -or -not $clientSecret) { throw "Client provisioning failed" }

$clientAuth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${clientId}:${clientSecret}"))
$tokenResp = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/oauth2/token" `
    -Headers @{ Authorization = "Basic $clientAuth"; "Content-Type" = "application/x-www-form-urlencoded" } `
    -Body "grant_type=client_credentials&scope=api:read"
$jwt = $tokenResp.access_token
if (-not $jwt) { throw "JWT access_token missing from /oauth2/token response" }

$jwks = Invoke-RestMethod -Method Get -Uri "$ArbiterUrl/oauth2/jwks"
if (-not $jwks.keys -or $jwks.keys.Count -lt 1) { throw "JWKS endpoint returned zero signing keys" }
Write-Host "Issued JWT and verified JWKS ($($jwks.keys.Count) key(s))"

# Poll until Tollgate gateways have synchronized the policy & warmed their leases.
$leasePollDeadline = (Get-Date).AddSeconds(20)
$leaseReady = $false
while ((Get-Date) -lt $leasePollDeadline) {
    $leases = Invoke-RestMethod -Method Get -Uri "$ArbiterUrl/api/v1/tenants/$tenantId/leases" -Headers $adminHeaders
    if ($leases -and $leases.Count -ge $GatewayUrls.Count) {
        $leaseReady = $true
        break
    }
    Start-Sleep -Milliseconds 300
}
if (-not $leaseReady) { throw "Tollgate did not acquire initial quota leases within timeout" }

for ($i = 1; $i -le 3; $i++) {
    $gwTarget = $GatewayUrls[($i - 1) % $GatewayUrls.Count]
    $resp = Invoke-WebRequest -Method Get -Uri "$gwTarget/api/v1/orders/$i" -Headers @{ Authorization = "Bearer $jwt" } -UseBasicParsing
    if ($resp.StatusCode -ne 200) {
        throw "Expected HTTP 200 on request $i via $gwTarget, got $($resp.StatusCode)"
    }
    $bodyObj = $resp.Content | ConvertFrom-Json
    if ($bodyObj.tenantId -ne $tenantId) {
        throw "Upstream did not receive verified X-Sentinel-Tenant-Id header"
    }
    Write-Host "Request $i allowed via $gwTarget (HTTP $($resp.StatusCode), upstream seq=$($bodyObj.seq))"
}

try {
    $null = Invoke-WebRequest -Method Get -Uri "$($GatewayUrls[0])/api/v1/orders/4" -Headers @{ Authorization = "Bearer $jwt" } -UseBasicParsing
    throw "Expected HTTP 429 on 4th request, but succeeded"
} catch {
    if (-not $_.Exception.Response) { throw }
    $status = [int]$_.Exception.Response.StatusCode
    if ($status -ne 429) {
        throw "Expected HTTP 429 on exhausted quota, got HTTP $status"
    }
    Write-Host "Request 4 rejected as expected (HTTP 429)"
}

# Poll Arbiter usage aggregates until all 4 events (3 allowed + 1 denied) are persisted.
$usageDeadline = (Get-Date).AddSeconds(15)
$verifiedUsage = $false
while ((Get-Date) -lt $usageDeadline) {
    $usage = Invoke-RestMethod -Method Get -Uri "$ArbiterUrl/api/v1/tenants/$tenantId/usage" -Headers $adminHeaders
    $allowedSum = ($usage | Measure-Object -Property allowedCount -Sum).Sum
    $deniedSum = ($usage | Measure-Object -Property deniedCount -Sum).Sum
    $costSum = ($usage | Measure-Object -Property totalCost -Sum).Sum
    if ($allowedSum -eq 3 -and $deniedSum -ge 1 -and $costSum -eq 3) {
        $verifiedUsage = $true
        Write-Host "Verified Arbiter usage aggregates: allowed=$allowedSum denied=$deniedSum cost=$costSum"
        break
    }
    Start-Sleep -Milliseconds 300
}
if (-not $verifiedUsage) { throw "Timed out waiting for expected usage aggregates (allowed=3, denied>=1, cost=3)" }

$audits = Invoke-RestMethod -Method Get -Uri "$ArbiterUrl/api/v1/tenants/$tenantId/audit-logs" -Headers $adminHeaders
if (-not $audits -or $audits.Count -lt 3) { throw "Expected audit log entries for tenant setup" }

# Strict PostgreSQL quota_windows conservation check (failures or missing rows MUST fail verification)
if (-not (Test-Path $ComposeFile)) {
    throw "Compose file not found for PostgreSQL verification: $ComposeFile"
}
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker CLI is required to verify PostgreSQL quota_windows invariants."
}
$null = & docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "Docker Engine daemon is unavailable for PostgreSQL verification."
}
$composeArgs = @("-f", $ComposeFile)
$overrideFile = if ($env:OVERRIDE_FILE) { $env:OVERRIDE_FILE } else { "" }
if ($overrideFile -and (Test-Path $overrideFile)) {
    $composeArgs += @("-f", $overrideFile)
}
$pgUser = if ($env:POSTGRES_USER) { $env:POSTGRES_USER } else { "sentinel" }
$pgDb = if ($env:POSTGRES_DB) { $env:POSTGRES_DB } else { "sentinel" }

$pgQuery = "SELECT available_pool || ',' || active_leased || ',' || settled_consumed || ',' || uncertain_expired || ',' || authorized_budget FROM quota_windows WHERE tenant_id = '$tenantId' ORDER BY window_start;"
$pgRes = & docker compose -f $ComposeFile exec -T postgres psql -v ON_ERROR_STOP=1 -U $pgUser -d $pgDb -tAc $pgQuery
if ($LASTEXITCODE -ne 0) {
    throw "PostgreSQL quota_windows verification query failed (exit $LASTEXITCODE)."
}
$rows = @($pgRes -split "`r?`n" | ForEach-Object { $_.Trim() } | Where-Object { $_ -ne "" })
if ($rows.Count -lt 1) {
    throw "Missing quota_windows record in PostgreSQL for tenant $tenantId."
}
foreach ($row in $rows) {
    $parts = $row.Split(",")
    if ($parts.Count -ne 5) {
        throw "Malformed quota_windows row: '$row'"
    }
    $sum = [int64]$parts[0] + [int64]$parts[1] + [int64]$parts[2] + [int64]$parts[3]
    $budget = [int64]$parts[4]
    if ($sum -ne $budget) {
        throw "PostgreSQL quota conservation mismatch: $($parts[0])+$($parts[1])+$($parts[2])+$($parts[3])=$sum != $budget"
    }
    if ($budget -ne 3) {
        throw "Expected authorized_budget=3 for strict policy, got $budget"
    }
    Write-Host "PostgreSQL conservation check passed: ($row)"
}

& docker compose @composeArgs restart tollgate-1
if ($LASTEXITCODE -ne 0) {
    throw "Failed to restart tollgate-1 for same-window recovery verification."
}
Wait-HttpReady -Url "$GatewayUrl/readyz" -Label "Tollgate after restart" -TimeoutSeconds 60
try {
    $null = Invoke-WebRequest -Method Get -Uri "$GatewayUrl/api/v1/orders/after-restart" -Headers @{ Authorization = "Bearer $jwt" } -UseBasicParsing
    throw "Expected HTTP 429 after same-window restart when strict quota was exhausted"
} catch {
    if (-not $_.Exception.Response -or [int]$_.Exception.Response.StatusCode -ne 429) { throw }
    Write-Host "Same-window restart recovery preserved strict quota exhaustion (HTTP 429)"
}

Write-Host "Vertical slice verification succeeded."
