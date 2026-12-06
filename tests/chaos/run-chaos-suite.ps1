[CmdletBinding()]
param(
    [string]$ComposeFile = "infra/docker-compose/docker-compose.yml",
    [string]$ArbiterUrl = "http://localhost:8080",
    [string]$Gw1Url = "http://localhost:8081",
    [string]$Gw2Url = "http://localhost:8082",
    [string]$Gw3Url = "http://localhost:8083",
    [string]$AdminUser = "sentinel-admin",
    [string]$AdminPass = "dev-only-admin-secret",
    [string]$UpstreamTarget = "http://upstream:8085"
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "BLOCKED: docker CLI not found."
}
$null = & docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "BLOCKED: Docker Engine daemon is not running."
}

$basic = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${AdminUser}:${AdminPass}"))
$adminHeaders = @{ Authorization = "Basic $basic"; "Content-Type" = "application/json" }

function Wait-HttpReady {
    param([string]$Url, [string]$Label, [int]$TimeoutSec = 90)
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-WebRequest -Method Get -Uri $Url -UseBasicParsing -TimeoutSec 3
            if ($r.StatusCode -eq 200) {
                Write-Host "READY: $Label ($Url)"
                return
            }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
    throw "Timed out waiting for $Label ($Url)"
}

function New-ChaosScenario {
    param([string]$Name, [int]$Quota, [string]$Mode)
    $ts = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    $tenant = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants" -Headers $adminHeaders -Body (@{ name = "chaos-$Name-$ts" } | ConvertTo-Json)
    $tid = $tenant.id
    $route = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants/$tid/routes" -Headers $adminHeaders -Body (@{
        name = "chaos"; method = "GET"; pathPattern = "/api/v1/chaos/*"; upstreamUrl = $UpstreamTarget; priority = 10; enabled = $true
    } | ConvertTo-Json)
    $null = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants/$tid/policies" -Headers $adminHeaders -Body (@{
        routeId = $route.id; name = "chaos-$Name"; requestsPerSecond = 1000; burstCapacity = 200
        quotaLimit = $Quota; quotaWindowSeconds = 120; enforcementMode = $Mode; requestCost = 1; priority = 10; enabled = $true
    } | ConvertTo-Json)
    $cred = Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/api/v1/tenants/$tid/clients" -Headers $adminHeaders -Body (@{ clientName = "chaos-cli"; scopes = "api:read" } | ConvertTo-Json)
    $cAuth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("$($cred.client.clientId):$($cred.plainClientSecret)"))
    $tok = (Invoke-RestMethod -Method Post -Uri "$ArbiterUrl/oauth2/token" -Headers @{ Authorization = "Basic $cAuth"; "Content-Type" = "application/x-www-form-urlencoded" } -Body "grant_type=client_credentials&scope=api:read").access_token
    return @{ TenantId = $tid; Token = $tok }
}

function Invoke-Burst {
    param([string]$Token, [int]$Count, [string[]]$Gateways)
    $allow = 0; $deny = 0; $err = 0
    for ($i = 1; $i -le $Count; $i++) {
        $gw = $Gateways[($i - 1) % $Gateways.Count]
        try {
            $resp = Invoke-WebRequest -Method Get -Uri "$gw/api/v1/chaos/$i" -Headers @{ Authorization = "Bearer $Token" } -UseBasicParsing -TimeoutSec 5
            if ($resp.StatusCode -eq 200) { $allow++ } else { $err++ }
        } catch {
            if ($_.Exception.Response -and [int]$_.Exception.Response.StatusCode -eq 429) {
                $deny++
            } else {
                $err++
            }
        }
    }
    return @{ Allowed = $allow; Denied = $deny; Errors = $err }
}

Wait-HttpReady -Url "$ArbiterUrl/actuator/health" -Label "arbiter"
Wait-HttpReady -Url "$Gw1Url/readyz" -Label "tollgate-1"
Wait-HttpReady -Url "$Gw2Url/readyz" -Label "tollgate-2"
Wait-HttpReady -Url "$Gw3Url/readyz" -Label "tollgate-3"

Write-Host "=== Experiment 1: Kill tollgate-2 (SIGKILL) + Strict Conservation ==="
$s1 = New-ChaosScenario -Name "killgw" -Quota 30 -Mode "STRICT"
$r1a = Invoke-Burst -Token $s1.Token -Count 15 -Gateways @($Gw1Url, $Gw2Url, $Gw3Url)
& docker compose -f $ComposeFile kill tollgate-2
$r1b = Invoke-Burst -Token $s1.Token -Count 30 -Gateways @($Gw1Url, $Gw3Url)
& docker compose -f $ComposeFile start tollgate-2
Wait-HttpReady -Url "$Gw2Url/readyz" -Label "tollgate-2 recovered"
$r1c = Invoke-Burst -Token $s1.Token -Count 20 -Gateways @($Gw1Url, $Gw2Url, $Gw3Url)
$tot1 = $r1a.Allowed + $r1b.Allowed + $r1c.Allowed
if ($tot1 -gt 30) { throw "INVARIANT VIOLATION: Exp1 allowed=$tot1 > 30" }
Write-Host "Exp1 STRICT passed: allowed=$tot1 <= 30"

Write-Host "=== Experiment 2: Arbiter Stop Outage + BOUNDED_20 Conservation ==="
$s2 = New-ChaosScenario -Name "arbiter" -Quota 50 -Mode "BOUNDED_20"
$r2a = Invoke-Burst -Token $s2.Token -Count 20 -Gateways @($Gw1Url, $Gw2Url, $Gw3Url)
& docker compose -f $ComposeFile stop arbiter
$r2b = Invoke-Burst -Token $s2.Token -Count 60 -Gateways @($Gw1Url, $Gw2Url, $Gw3Url)
& docker compose -f $ComposeFile start arbiter
Wait-HttpReady -Url "$ArbiterUrl/actuator/health" -Label "arbiter recovered"
$r2c = Invoke-Burst -Token $s2.Token -Count 20 -Gateways @($Gw1Url, $Gw2Url, $Gw3Url)
$tot2 = $r2a.Allowed + $r2b.Allowed + $r2c.Allowed
if ($tot2 -gt 60) { throw "INVARIANT VIOLATION: Exp2 allowed=$tot2 > 60" }
Write-Host "Exp2 BOUNDED_20 passed: allowed=$tot2 <= 60"

Write-Host "=== Experiment 3: PostgreSQL Restart Recovery ==="
& docker compose -f $ComposeFile restart postgres
Wait-HttpReady -Url "$ArbiterUrl/actuator/health" -Label "arbiter post-postgres-restart"
$s3 = New-ChaosScenario -Name "pgrestart" -Quota 5 -Mode "STRICT"
$r3 = Invoke-Burst -Token $s3.Token -Count 8 -Gateways @($Gw1Url)
if ($r3.Allowed -gt 5 -or $r3.Denied -lt 3) { throw "INVARIANT VIOLATION: Exp3 $($r3 | ConvertTo-Json -Compress)" }
Write-Host "Exp3 passed: allowed=$($r3.Allowed), denied=$($r3.Denied)"

Write-Host "=== Experiment 4: Network Partition of tollgate-3 ==="
$netName = (& docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' sentinel-tollgate-3).Trim()
& docker network disconnect $netName sentinel-tollgate-3
$s4 = New-ChaosScenario -Name "partition" -Quota 20 -Mode "STRICT"
$r4a = Invoke-Burst -Token $s4.Token -Count 25 -Gateways @($Gw1Url, $Gw2Url)
& docker network connect $netName sentinel-tollgate-3
Wait-HttpReady -Url "$Gw3Url/readyz" -Label "tollgate-3 healed"
$r4b = Invoke-Burst -Token $s4.Token -Count 15 -Gateways @($Gw1Url, $Gw2Url, $Gw3Url)
$tot4 = $r4a.Allowed + $r4b.Allowed
if ($tot4 -gt 20) { throw "INVARIANT VIOLATION: Exp4 allowed=$tot4 > 20" }
Write-Host "Exp4 passed: allowed=$tot4 <= 20"

Write-Host "=== Experiment 5: Control-Plane Pause/Unpause ==="
& docker compose -f $ComposeFile pause arbiter
Start-Sleep -Seconds 3
& docker compose -f $ComposeFile unpause arbiter
Wait-HttpReady -Url "$ArbiterUrl/actuator/health" -Label "arbiter unpaused"

Write-Host "ALL CHAOS EXPERIMENTS PASSED"
