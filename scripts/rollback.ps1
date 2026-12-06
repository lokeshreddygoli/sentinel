[CmdletBinding()]
param(
    [string]$ComposeFile = "",
    [string]$OverrideFile = "",
    [string]$StateDir = ".sentinel-releases",
    [string]$RollbackTag = ""
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "BLOCKED: docker CLI not found."
}
$null = & docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "BLOCKED: Docker Engine daemon is not running."
}

function Protect-ReleasePath {
    param([string]$TargetPath)
    $currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
    $admins = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinAdministratorsSid, $null)
    $system = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::LocalSystemSid, $null)
    $acl = Get-Acl -LiteralPath $TargetPath
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($existing in @($acl.Access)) {
        $null = $acl.RemoveAccessRule($existing)
    }
    foreach ($sid in @($currentUser, $admins, $system)) {
        $rule = New-Object System.Security.AccessControl.FileSystemAccessRule($sid, [System.Security.AccessControl.FileSystemRights]::FullControl, [System.Security.AccessControl.InheritanceFlags]::None, [System.Security.AccessControl.PropagationFlags]::None, [System.Security.AccessControl.AccessControlType]::Allow)
        $acl.AddAccessRule($rule)
    }
    Set-Acl -LiteralPath $TargetPath -AclObject $acl
}

if (-not $RollbackTag -and $env:ROLLBACK_TAG) {
    $RollbackTag = $env:ROLLBACK_TAG
}

$callerCompose = $ComposeFile
$callerOverride = $OverrideFile
$releasesDir = Join-Path $StateDir "releases"
$prevEnvPath = Join-Path $StateDir "previous.env"
$prevComposePath = Join-Path $StateDir "previous-compose.yml"
$snapshotPath = ""
$meta = @{}

function Read-EnvRecord {
    param([string]$Path)
    $h = @{}
    Get-Content $Path | ForEach-Object {
        if ($_ -match '^([^=]+)=(.*)$') { $h[$matches[1]] = $matches[2].Trim() }
    }
    return $h
}

function Assert-ImmutableTag {
    param([string]$Tag)
    if (-not $Tag -or $Tag -in @("latest", "dev", "dev-local", "local", "main", "master", "edge", "nightly", "stable", "canary", "head", "snapshot", "test") -or $Tag -match '-(dev|local)$') {
        throw "Refusing mutable rollback tag '$Tag'."
    }
    if ($Tag -notmatch '^(v?[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.-]+)?|sha-[0-9a-fA-F]{7,}(-[0-9A-Za-z._-]+)?|(rel|demo|ci)-[0-9A-Za-z._-]+)$') {
        throw "Rollback tag '$Tag' must be version-based or SHA-based."
    }
}

if ($RollbackTag) {
    Assert-ImmutableTag -Tag $RollbackTag
    $releaseRecord = Join-Path $releasesDir "$RollbackTag.env"
    if (-not (Test-Path $releaseRecord)) {
        throw "Unknown rollback target '$RollbackTag': verified release record not found at $releaseRecord."
    }
    $meta = Read-EnvRecord -Path $releaseRecord
    if ($meta["SENTINEL_IMAGE_TAG"] -ne $RollbackTag) {
        throw "Corrupted release record $releaseRecord : tag mismatch ($($meta['SENTINEL_IMAGE_TAG']) != $RollbackTag)."
    }
    $tagSnapshot = Join-Path $releasesDir "$RollbackTag-compose.yml"
    if (Test-Path $tagSnapshot) { $snapshotPath = $tagSnapshot }
    Write-Host "Restoring verified immutable release '$RollbackTag'..."
} elseif (Test-Path $prevEnvPath) {
    $meta = Read-EnvRecord -Path $prevEnvPath
    $tag = $meta["SENTINEL_IMAGE_TAG"]
    $tagSnapshot = if ($tag) { Join-Path $releasesDir "$tag-compose.yml" } else { "" }
    if ($tagSnapshot -and (Test-Path $tagSnapshot)) { $snapshotPath = $tagSnapshot }
    elseif (Test-Path $prevComposePath) { $snapshotPath = $prevComposePath }
    Write-Host "Restoring previous verified release '$tag' from $prevEnvPath..."
} else {
    throw "No previous verified release recorded in $prevEnvPath and no -RollbackTag supplied."
}

$targetTag = $meta["SENTINEL_IMAGE_TAG"]
Assert-ImmutableTag -Tag $targetTag

$recCompose = if ($meta.ContainsKey("COMPOSE_FILE") -and $meta["COMPOSE_FILE"]) { $meta["COMPOSE_FILE"] } else { "infra/docker-compose/docker-compose.yml" }
$recOverride = if ($meta.ContainsKey("OVERRIDE_FILE")) { $meta["OVERRIDE_FILE"] } else { "" }

if ($callerCompose -and ($callerCompose -ne $recCompose)) {
    throw "Requested -ComposeFile '$callerCompose' is incompatible with recorded '$recCompose'."
}
if ($callerOverride -and ($callerOverride -ne $recOverride)) {
    throw "Requested -OverrideFile '$callerOverride' is incompatible with recorded '$recOverride'."
}

foreach ($k in @("SENTINEL_IMAGE_TAG", "ARBITER_IMAGE", "TOLLGATE_GATEWAY_IMAGE", "TOLLGATE_SIDECAR_IMAGE", "UPSTREAM_IMAGE")) {
    if (-not $meta.ContainsKey($k) -or -not $meta[$k]) {
        throw "Missing required field '$k' in release metadata."
    }
    [Environment]::SetEnvironmentVariable($k, $meta[$k], "Process")
}

$sidecarOn = ($meta["SIDECAR_ENABLED"] -eq "true")
$profileArgs = if ($sidecarOn) { @("--profile", "sidecar") } else { @() }

$composeArgs = if ($snapshotPath -and (Test-Path $snapshotPath)) {
    @("-f", $snapshotPath)
} else {
    if (-not (Test-Path -LiteralPath $recCompose)) { throw "Compose file missing: $recCompose" }
    $a = @("-f", $recCompose)
    if ($recOverride) {
        if (-not (Test-Path -LiteralPath $recOverride)) { throw "Override Compose file missing: $recOverride" }
        $a += @("-f", $recOverride)
    }
    $a
}

$imgMap = [ordered]@{
    "UPSTREAM_IMAGE_ID"         = $meta["UPSTREAM_IMAGE"]
    "ARBITER_IMAGE_ID"          = $meta["ARBITER_IMAGE"]
    "TOLLGATE_GATEWAY_IMAGE_ID" = $meta["TOLLGATE_GATEWAY_IMAGE"]
    "TOLLGATE_SIDECAR_IMAGE_ID" = $meta["TOLLGATE_SIDECAR_IMAGE"]
}
foreach ($kv in $imgMap.GetEnumerator()) {
    $expected = $meta[$kv.Key]
    if (-not $expected -or ($expected -notlike "sha256:*")) {
        throw "Missing or invalid digest metadata for $($kv.Key) ('$expected')."
    }
    $actualId = (& docker image inspect --format '{{.Id}}' $kv.Value 2>$null)
    if ($LASTEXITCODE -ne 0 -or -not $actualId) {
        throw "Immutable rollback image $($kv.Value) missing locally (rollback never rebuilds)."
    }
    if ($actualId.Trim() -ne $expected) {
        throw "Digest mismatch for rollback image $($kv.Value): expected $expected, found $($actualId.Trim())"
    }
}

& docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 90 postgres
if ($LASTEXITCODE -ne 0) { throw "Rollback failed ensuring postgres" }
& docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 60 upstream
if ($LASTEXITCODE -ne 0) { throw "Rollback failed on upstream" }
& docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 120 arbiter
if ($LASTEXITCODE -ne 0) { throw "Rollback failed on arbiter" }

foreach ($gw in @("tollgate-1", "tollgate-2", "tollgate-3")) {
    & docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 90 $gw
    if ($LASTEXITCODE -ne 0) { throw "Rollback failed on $gw" }
}
if ($sidecarOn) {
    & docker compose @composeArgs --profile sidecar up -d --no-deps --no-build --pull never --wait --wait-timeout 90 tollgate-sidecar
    if ($LASTEXITCODE -ne 0) { throw "Rollback failed on tollgate-sidecar" }
} else {
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $svcCid = (& docker compose @composeArgs --profile sidecar ps -aq tollgate-sidecar 2>$null)
        if ($svcCid) { & docker compose @composeArgs --profile sidecar rm -fs tollgate-sidecar 2>$null | Out-Null }
        $namedCid = (& docker ps -aq --filter "name=^sentinel-tollgate-sidecar$" 2>$null)
        if ($namedCid) { & docker rm -f sentinel-tollgate-sidecar 2>$null | Out-Null }
    } finally {
        $ErrorActionPreference = $prevPref
    }
}

& docker compose @composeArgs up -d --no-deps --no-build --pull never prometheus grafana
if ($LASTEXITCODE -ne 0) { throw "Rollback failed on prometheus/grafana" }

& docker compose @composeArgs exec -T upstream wget -qO- http://127.0.0.1:8085/healthz | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Post-rollback upstream /healthz failed" }

if ($recOverride -match "mtls") {
    & docker compose @composeArgs exec -T arbiter sh -c 'printf "GET /actuator/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n" | openssl s_client -quiet -connect 127.0.0.1:8080 -CAfile /etc/sentinel/certs/ca.crt -verify_return_error 2>/dev/null | grep -q "\"UP\""' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Post-rollback arbiter mTLS/HTTPS health check failed" }
    foreach ($gw in @("tollgate-1", "tollgate-2", "tollgate-3")) {
        & docker compose @composeArgs exec -T $gw /usr/local/bin/tollgate-gateway -healthcheck
        if ($LASTEXITCODE -ne 0) { throw "Post-rollback mTLS readiness failed on $gw" }
        Write-Host "Post-rollback healthy via mTLS probe: $gw"
    }
    if ($sidecarOn) {
        & docker compose @composeArgs --profile sidecar exec -T tollgate-sidecar /usr/local/bin/tollgate-sidecar -healthcheck
        if ($LASTEXITCODE -ne 0) { throw "Post-rollback mTLS readiness failed on tollgate-sidecar" }
        Write-Host "Post-rollback healthy via mTLS probe: tollgate-sidecar"
    }
} else {
    $rArb = Invoke-WebRequest -Method Get -Uri "http://localhost:8080/actuator/health" -UseBasicParsing -TimeoutSec 5
    if ($rArb.StatusCode -ne 200) { throw "Post-rollback arbiter readiness failed" }
    foreach ($ep in @("http://localhost:9101/readyz", "http://localhost:9102/readyz", "http://localhost:9103/readyz")) {
        $r = Invoke-WebRequest -Method Get -Uri $ep -UseBasicParsing -TimeoutSec 5
        if ($r.StatusCode -ne 200) { throw "Post-rollback readiness failed at $ep" }
        Write-Host "Post-rollback healthy: $ep (HTTP 200)"
    }
    if ($sidecarOn) {
        $rSc = Invoke-WebRequest -Method Get -Uri "http://localhost:8092/readyz" -UseBasicParsing -TimeoutSec 5
        if ($rSc.StatusCode -ne 200) { throw "Post-rollback sidecar readiness failed at http://localhost:8092/readyz" }
        Write-Host "Post-rollback healthy: http://localhost:8092/readyz (HTTP 200)"
    }
}

function Assert-RolledBackContainer {
    param([string]$ServiceName, [string]$ExpectedImageId)
    $cid = (& docker compose @composeArgs @profileArgs ps -q $ServiceName | Select-Object -First 1)
    if ($LASTEXITCODE -ne 0 -or -not $cid) { throw "Rolled-back container '$ServiceName' missing." }
    $actual = (& docker inspect --format '{{.Image}}' $cid.Trim()).Trim()
    if ($actual -ne $ExpectedImageId) { throw "Rolled-back container '$ServiceName' image mismatch: expected $ExpectedImageId, got $actual" }
    Write-Host "Verified rolled-back container image identity: $ServiceName -> $actual"
}

Assert-RolledBackContainer -ServiceName "upstream" -ExpectedImageId $meta["UPSTREAM_IMAGE_ID"]
Assert-RolledBackContainer -ServiceName "arbiter" -ExpectedImageId $meta["ARBITER_IMAGE_ID"]
foreach ($gw in @("tollgate-1", "tollgate-2", "tollgate-3")) {
    Assert-RolledBackContainer -ServiceName $gw -ExpectedImageId $meta["TOLLGATE_GATEWAY_IMAGE_ID"]
}
if ($sidecarOn) {
    Assert-RolledBackContainer -ServiceName "tollgate-sidecar" -ExpectedImageId $meta["TOLLGATE_SIDECAR_IMAGE_ID"]
} else {
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $svcCid = (& docker compose @composeArgs --profile sidecar ps -aq tollgate-sidecar 2>$null)
        $namedCid = (& docker ps -aq --filter "name=^sentinel-tollgate-sidecar$" 2>$null)
    } finally {
        $ErrorActionPreference = $prevPref
    }
    if (($svcCid -and $svcCid.Trim()) -or ($namedCid -and $namedCid.Trim())) {
        throw "Expected container 'tollgate-sidecar' (sentinel-tollgate-sidecar) to be absent when sidecar is disabled after rollback."
    }
    Write-Host "Verified rolled-back container absent: tollgate-sidecar (sentinel-tollgate-sidecar)"
}

$curEnvDest = Join-Path $StateDir "current.env"
$curComposeDest = Join-Path $StateDir "current-compose.yml"
$relRecord = Join-Path $releasesDir "$targetTag.env"
if (Test-Path $relRecord) {
    Copy-Item -Force $relRecord $curEnvDest
    Protect-ReleasePath -TargetPath $curEnvDest
} elseif (Test-Path $prevEnvPath) {
    Copy-Item -Force $prevEnvPath $curEnvDest
    Protect-ReleasePath -TargetPath $curEnvDest
}
if ($snapshotPath -and (Test-Path $snapshotPath)) {
    if ((Resolve-Path $snapshotPath).Path -ne (Resolve-Path $curComposeDest -ErrorAction SilentlyContinue).Path) {
        Copy-Item -Force $snapshotPath $curComposeDest
    }
    Protect-ReleasePath -TargetPath $curComposeDest
}

Write-Host "Rollback to release $targetTag verified and completed."
