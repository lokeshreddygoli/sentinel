[CmdletBinding()]
param(
    [string]$ComposeFile = "infra/docker-compose/docker-compose.yml",
    [string]$OverrideFile = "",
    [string]$StateDir = ".sentinel-releases",
    [string]$ImageTag = "",
    [bool]$AutoRollback = $true,
    [switch]$EnableSidecar
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "BLOCKED: docker CLI not found."
}
$null = & docker info 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "BLOCKED: Docker Engine daemon is not running."
}

if (-not $OverrideFile -and $env:OVERRIDE_FILE) {
    $OverrideFile = $env:OVERRIDE_FILE
}
if (-not $ImageTag -and $env:SENTINEL_IMAGE_TAG) {
    $ImageTag = $env:SENTINEL_IMAGE_TAG
}
if (-not $ImageTag) {
    $ImageTag = "rel-" + (Get-Date).ToUniversalTime().ToString("yyyyMMddHHmmss")
}
function Assert-ImmutableTag {
    param([string]$Tag)
    if (-not $Tag -or $Tag -in @("latest", "dev", "dev-local", "local", "main", "master", "edge", "nightly", "stable", "canary", "head", "snapshot", "test") -or $Tag -match '-(dev|local)$') {
        throw "Refusing mutable image tag '$Tag' (immutable version or SHA tag required)."
    }
    if ($Tag -notmatch '^(v?[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.-]+)?|sha-[0-9a-fA-F]{7,}(-[0-9A-Za-z._-]+)?|(rel|demo|ci)-[0-9A-Za-z._-]+)$') {
        throw "Image tag '$Tag' must be version-based (e.g. v1.0.0, rel-...) or SHA-based (e.g. sha-<commit>)."
    }
}

function Assert-ImmutableImageRef {
    param([string]$Ref)
    if ($Ref -match '@sha256:[0-9a-f]{64}$') { return }
    $lastSeg = ($Ref -split '/')[-1]
    if ($lastSeg -notmatch ':') {
        throw "Image reference '$Ref' must include an immutable version/SHA tag or @sha256 digest."
    }
    Assert-ImmutableTag -Tag ($lastSeg -split ':')[-1]
}

Assert-ImmutableTag -Tag $ImageTag

$sidecarOn = [bool]$EnableSidecar -or ($env:ENABLE_SIDECAR -eq "true") -or (("," + $env:COMPOSE_PROFILES + ",") -match ",sidecar,")

if (-not (Test-Path -LiteralPath $ComposeFile)) {
    throw "Compose file not found: $ComposeFile"
}
$composeArgs = @("-f", $ComposeFile)
if ($OverrideFile) {
    if (-not (Test-Path -LiteralPath $OverrideFile)) {
        throw "Override Compose file not found: $OverrideFile"
    }
    $composeArgs += @("-f", $OverrideFile)
}
$profileArgs = if ($sidecarOn) { @("--profile", "sidecar") } else { @() }

$finalArbiter = if ($env:ARBITER_IMAGE) { $env:ARBITER_IMAGE } else { "sentinel-arbiter:$ImageTag" }
$finalGw = if ($env:TOLLGATE_GATEWAY_IMAGE) { $env:TOLLGATE_GATEWAY_IMAGE } else { "sentinel-tollgate-gateway:$ImageTag" }
$finalSidecar = if ($env:TOLLGATE_SIDECAR_IMAGE) { $env:TOLLGATE_SIDECAR_IMAGE } else { "sentinel-tollgate-sidecar:$ImageTag" }
$finalUpstream = if ($env:UPSTREAM_IMAGE) { $env:UPSTREAM_IMAGE } else { "sentinel-upstream:$ImageTag" }
Assert-ImmutableImageRef -Ref $finalArbiter
Assert-ImmutableImageRef -Ref $finalGw
Assert-ImmutableImageRef -Ref $finalSidecar
Assert-ImmutableImageRef -Ref $finalUpstream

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
    $inherit = if (Test-Path -LiteralPath $TargetPath -PathType Container) {
        [System.Security.AccessControl.InheritanceFlags]"ContainerInherit,ObjectInherit"
    } else {
        [System.Security.AccessControl.InheritanceFlags]::None
    }
    foreach ($sid in @($currentUser, $admins, $system)) {
        $rule = New-Object System.Security.AccessControl.FileSystemAccessRule($sid, [System.Security.AccessControl.FileSystemRights]::FullControl, $inherit, [System.Security.AccessControl.PropagationFlags]::None, [System.Security.AccessControl.AccessControlType]::Allow)
        $acl.AddAccessRule($rule)
    }
    Set-Acl -LiteralPath $TargetPath -AclObject $acl
}

$releasesDir = Join-Path $StateDir "releases"
New-Item -ItemType Directory -Force -Path $StateDir, $releasesDir | Out-Null
Protect-ReleasePath -TargetPath $StateDir
Protect-ReleasePath -TargetPath $releasesDir

$candTag = "cand-$ImageTag-$((Get-Date).ToUniversalTime().ToString('yyyyMMddHHmmss'))-$PID"
$env:SENTINEL_IMAGE_TAG = $candTag
$env:ARBITER_IMAGE = "sentinel-arbiter:$candTag"
$env:TOLLGATE_GATEWAY_IMAGE = "sentinel-tollgate-gateway:$candTag"
$env:TOLLGATE_SIDECAR_IMAGE = "sentinel-tollgate-sidecar:$candTag"
$env:UPSTREAM_IMAGE = "sentinel-upstream:$candTag"

function Remove-CandidateImages {
    foreach ($c in @($env:ARBITER_IMAGE, $env:TOLLGATE_GATEWAY_IMAGE, $env:TOLLGATE_SIDECAR_IMAGE, $env:UPSTREAM_IMAGE)) {
        & docker image rm -f $c 2>$null | Out-Null
    }
}

Write-Host "Preparing pinned external infrastructure images before --pull never..."
& docker compose @composeArgs pull --policy missing postgres prometheus grafana 2>$null
if ($LASTEXITCODE -ne 0) {
    & docker compose @composeArgs pull postgres prometheus grafana
    if ($LASTEXITCODE -ne 0) { throw "Failed to prepare required pinned external infrastructure images." }
}

Write-Host "Building candidate release images ($candTag)..."
& docker compose @composeArgs --profile sidecar build arbiter upstream tollgate-1 tollgate-sidecar
if ($LASTEXITCODE -ne 0) {
    Remove-CandidateImages
    throw "Docker image build failed."
}

$arbiterId = (& docker image inspect --format '{{.Id}}' $env:ARBITER_IMAGE).Trim()
$gwId = (& docker image inspect --format '{{.Id}}' $env:TOLLGATE_GATEWAY_IMAGE).Trim()
$sidecarId = (& docker image inspect --format '{{.Id}}' $env:TOLLGATE_SIDECAR_IMAGE).Trim()
$upId = (& docker image inspect --format '{{.Id}}' $env:UPSTREAM_IMAGE).Trim()

$releaseRecordPath = Join-Path $releasesDir "$ImageTag.env"
$releaseComposePath = Join-Path $releasesDir "$ImageTag-compose.yml"
$recordedIds = @{}
if (Test-Path $releaseRecordPath) {
    Get-Content $releaseRecordPath | ForEach-Object {
        if ($_ -match '^([^=]+_IMAGE_ID)=(.*)$') { $recordedIds[$matches[1]] = $matches[2].Trim() }
    }
}

function Assert-ImmutableMatch {
    param([string]$FinalRef, [string]$CandId, [string]$KeyName)
    if ($recordedIds.ContainsKey($KeyName) -and $recordedIds[$KeyName] -and ($CandId -ne $recordedIds[$KeyName])) {
        Remove-CandidateImages
        throw "Refusing to overwrite existing immutable release tag '$ImageTag' ($FinalRef): expected $($recordedIds[$KeyName]), built $CandId."
    }
    $existing = (& docker image inspect --format '{{.Id}}' $FinalRef 2>$null)
    if ($LASTEXITCODE -eq 0 -and $existing -and ($CandId -ne $existing.Trim())) {
        Remove-CandidateImages
        throw "Refusing to overwrite existing Docker tag ${FinalRef}: existing $($existing.Trim()) != candidate $CandId."
    }
}

Assert-ImmutableMatch -FinalRef $finalArbiter -CandId $arbiterId -KeyName "ARBITER_IMAGE_ID"
Assert-ImmutableMatch -FinalRef $finalGw -CandId $gwId -KeyName "TOLLGATE_GATEWAY_IMAGE_ID"
Assert-ImmutableMatch -FinalRef $finalSidecar -CandId $sidecarId -KeyName "TOLLGATE_SIDECAR_IMAGE_ID"
Assert-ImmutableMatch -FinalRef $finalUpstream -CandId $upId -KeyName "UPSTREAM_IMAGE_ID"

& docker tag $env:ARBITER_IMAGE $finalArbiter
& docker tag $env:TOLLGATE_GATEWAY_IMAGE $finalGw
& docker tag $env:TOLLGATE_SIDECAR_IMAGE $finalSidecar
& docker tag $env:UPSTREAM_IMAGE $finalUpstream
Remove-CandidateImages

$env:SENTINEL_IMAGE_TAG = $ImageTag
$env:ARBITER_IMAGE = $finalArbiter
$env:TOLLGATE_GATEWAY_IMAGE = $finalGw
$env:TOLLGATE_SIDECAR_IMAGE = $finalSidecar
$env:UPSTREAM_IMAGE = $finalUpstream

$curEnvPath = Join-Path $StateDir "current.env"
$prevEnvPath = Join-Path $StateDir "previous.env"
$curComposePath = Join-Path $StateDir "current-compose.yml"
$prevComposePath = Join-Path $StateDir "previous-compose.yml"
$stgEnvPath = Join-Path $StateDir "staging.env"
$stgComposePath = Join-Path $StateDir "staging-compose.yml"

# --no-interpolate ensures secret environment placeholders are never resolved to disk.
& docker compose @composeArgs @profileArgs config --no-interpolate | Set-Content -Path $stgComposePath -Encoding UTF8
if ($LASTEXITCODE -ne 0) { throw "Failed to render Compose spec for $ImageTag" }
Protect-ReleasePath -TargetPath $stgComposePath

@(
    "SENTINEL_IMAGE_TAG=$ImageTag"
    "ARBITER_IMAGE=$finalArbiter"
    "ARBITER_IMAGE_ID=$arbiterId"
    "TOLLGATE_GATEWAY_IMAGE=$finalGw"
    "TOLLGATE_GATEWAY_IMAGE_ID=$gwId"
    "TOLLGATE_SIDECAR_IMAGE=$finalSidecar"
    "TOLLGATE_SIDECAR_IMAGE_ID=$sidecarId"
    "UPSTREAM_IMAGE=$finalUpstream"
    "UPSTREAM_IMAGE_ID=$upId"
    "COMPOSE_FILE=$ComposeFile"
    "OVERRIDE_FILE=$OverrideFile"
    "SIDECAR_ENABLED=$(if ($sidecarOn) { 'true' } else { 'false' })"
    "DEPLOYED_AT=$((Get-Date).ToUniversalTime().ToString('o'))"
) | Set-Content -Path $stgEnvPath -Encoding UTF8
Protect-ReleasePath -TargetPath $stgEnvPath

function Assert-ContainerIdentity {
    param([string]$ServiceName, [string]$ExpectedImageId)
    $cid = (& docker compose @composeArgs @profileArgs ps -q $ServiceName | Select-Object -First 1)
    if ($LASTEXITCODE -ne 0 -or -not $cid) {
        throw "Expected running container for service '$ServiceName' not found."
    }
    $actual = (& docker inspect --format '{{.Image}}' $cid.Trim()).Trim()
    if ($actual -ne $ExpectedImageId) {
        throw "Container '$ServiceName' image mismatch: expected $ExpectedImageId, got $actual"
    }
    Write-Host "Verified container image identity: $ServiceName -> $actual"
}

function Remove-DisabledSidecar {
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $svcCid = (& docker compose @composeArgs --profile sidecar ps -aq tollgate-sidecar 2>$null)
        if ($svcCid) {
            & docker compose @composeArgs --profile sidecar rm -fs tollgate-sidecar 2>$null | Out-Null
        }
        $namedCid = (& docker ps -aq --filter "name=^sentinel-tollgate-sidecar$" 2>$null)
        if ($namedCid) {
            & docker rm -f sentinel-tollgate-sidecar 2>$null | Out-Null
        }
    } finally {
        $ErrorActionPreference = $prevPref
    }
}

function Assert-ContainerAbsent {
    param([string]$ServiceName, [string]$ContainerName)
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $svcCid = (& docker compose @composeArgs --profile sidecar ps -aq $ServiceName 2>$null)
        $namedCid = (& docker ps -aq --filter "name=^${ContainerName}$" 2>$null)
    } finally {
        $ErrorActionPreference = $prevPref
    }
    if (($svcCid -and $svcCid.Trim()) -or ($namedCid -and $namedCid.Trim())) {
        throw "Expected container '$ServiceName' ($ContainerName) to be absent when sidecar is disabled, but found an existing container."
    }
    Write-Host "Verified container absent: $ServiceName ($ContainerName)"
}

try {
    Write-Host "Stage 1/5: Ensuring postgres & upstream healthy..."
    & docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 90 postgres
    if ($LASTEXITCODE -ne 0) { throw "postgres stage failed" }
    & docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 60 upstream
    if ($LASTEXITCODE -ne 0) { throw "upstream stage failed" }

    Write-Host "Stage 2/5: Rolling out arbiter (Flyway V1-V5)..."
    & docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 120 arbiter
    if ($LASTEXITCODE -ne 0) { throw "arbiter stage failed" }

    Write-Host "Stage 3/5: Staged rolling update (tollgate-1 -> tollgate-2 -> tollgate-3) and enabled sidecar..."
    foreach ($gw in @("tollgate-1", "tollgate-2", "tollgate-3")) {
        Write-Host "  Rolling $gw..."
        & docker compose @composeArgs up -d --no-deps --no-build --pull never --wait --wait-timeout 90 $gw
        if ($LASTEXITCODE -ne 0) { throw "gateway stage failed on $gw" }
    }
    if ($sidecarOn) {
        Write-Host "  Deploying optional tollgate-sidecar..."
        & docker compose @composeArgs --profile sidecar up -d --no-deps --no-build --pull never --wait --wait-timeout 90 tollgate-sidecar
        if ($LASTEXITCODE -ne 0) { throw "sidecar stage failed" }
    } else {
        Write-Host "  Removing any older tollgate-sidecar (sidecar disabled)..."
        Remove-DisabledSidecar
    }

    Write-Host "Stage 4/5: Starting pinned prometheus & grafana..."
    & docker compose @composeArgs up -d --no-deps --no-build --pull never prometheus grafana
    if ($LASTEXITCODE -ne 0) { throw "monitoring stage failed" }

    Write-Host "Stage 5/5: Running end-of-rollout health & container image assertions..."
    & docker compose @composeArgs exec -T upstream wget -qO- http://127.0.0.1:8085/healthz | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "upstream /healthz verification failed" }

    if ($OverrideFile -match "mtls") {
        & docker compose @composeArgs exec -T arbiter sh -c 'printf "GET /actuator/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n" | openssl s_client -quiet -connect 127.0.0.1:8080 -CAfile /etc/sentinel/certs/ca.crt -verify_return_error 2>/dev/null | grep -q "\"UP\""' | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "arbiter mTLS/HTTPS health check failed" }
        foreach ($gw in @("tollgate-1", "tollgate-2", "tollgate-3")) {
            & docker compose @composeArgs exec -T $gw /usr/local/bin/tollgate-gateway -healthcheck
            if ($LASTEXITCODE -ne 0) { throw "mTLS readiness probe failed on $gw" }
            Write-Host "Verified healthy via mTLS probe: $gw"
        }
        if ($sidecarOn) {
            & docker compose @composeArgs --profile sidecar exec -T tollgate-sidecar /usr/local/bin/tollgate-sidecar -healthcheck
            if ($LASTEXITCODE -ne 0) { throw "mTLS readiness probe failed on tollgate-sidecar" }
            Write-Host "Verified healthy via mTLS probe: tollgate-sidecar"
        }
    } else {
        $rArb = Invoke-WebRequest -Method Get -Uri "http://localhost:8080/actuator/health" -UseBasicParsing -TimeoutSec 5
        if ($rArb.StatusCode -ne 200) { throw "Arbiter health check failed" }
        foreach ($ep in @("http://localhost:9101/readyz", "http://localhost:9102/readyz", "http://localhost:9103/readyz")) {
            $r = Invoke-WebRequest -Method Get -Uri $ep -UseBasicParsing -TimeoutSec 5
            if ($r.StatusCode -ne 200) { throw "Health assertion failed at $ep" }
            Write-Host "Verified healthy: $ep (HTTP 200)"
        }
        if ($sidecarOn) {
            $rSc = Invoke-WebRequest -Method Get -Uri "http://localhost:8092/readyz" -UseBasicParsing -TimeoutSec 5
            if ($rSc.StatusCode -ne 200) { throw "Sidecar health assertion failed at http://localhost:8092/readyz" }
            Write-Host "Verified healthy: http://localhost:8092/readyz (HTTP 200)"
        }
    }

    Assert-ContainerIdentity -ServiceName "upstream" -ExpectedImageId $upId
    Assert-ContainerIdentity -ServiceName "arbiter" -ExpectedImageId $arbiterId
    foreach ($gw in @("tollgate-1", "tollgate-2", "tollgate-3")) {
        Assert-ContainerIdentity -ServiceName $gw -ExpectedImageId $gwId
    }
    if ($sidecarOn) {
        Assert-ContainerIdentity -ServiceName "tollgate-sidecar" -ExpectedImageId $sidecarId
    } else {
        Assert-ContainerAbsent -ServiceName "tollgate-sidecar" -ContainerName "sentinel-tollgate-sidecar"
    }
} catch {
    Write-Warning "Rollout of tag $ImageTag failed: $_"
    Remove-Item -Force -ErrorAction SilentlyContinue $stgEnvPath, $stgComposePath
    if ($AutoRollback -and (Test-Path $curEnvPath)) {
        $lastGoodTag = ""
        Get-Content $curEnvPath | ForEach-Object {
            if ($_ -match '^SENTINEL_IMAGE_TAG=(.*)$') { $lastGoodTag = $matches[1].Trim() }
        }
        if ($lastGoodTag) {
            Write-Warning "Triggering automatic rollback to last verified release '$lastGoodTag'..."
            foreach ($ev in @("ARBITER_IMAGE", "TOLLGATE_GATEWAY_IMAGE", "TOLLGATE_SIDECAR_IMAGE", "UPSTREAM_IMAGE", "OVERRIDE_FILE", "COMPOSE_FILE", "ENABLE_SIDECAR", "COMPOSE_PROFILES", "SENTINEL_IMAGE_TAG")) {
                [Environment]::SetEnvironmentVariable($ev, $null, "Process")
            }
            & (Join-Path $PSScriptRoot "rollback.ps1") -StateDir $StateDir -RollbackTag $lastGoodTag
        }
    }
    throw
}

if (Test-Path $curEnvPath) {
    $priorTag = ""
    Get-Content $curEnvPath | ForEach-Object { if ($_ -match '^SENTINEL_IMAGE_TAG=(.*)$') { $priorTag = $matches[1].Trim() } }
    if ($priorTag -and ($priorTag -ne $ImageTag)) {
        Copy-Item -Force $curEnvPath $prevEnvPath
        Protect-ReleasePath -TargetPath $prevEnvPath
        if (Test-Path $curComposePath) {
            Copy-Item -Force $curComposePath $prevComposePath
            Protect-ReleasePath -TargetPath $prevComposePath
        }
    }
}

Copy-Item -Force $stgEnvPath $releaseRecordPath
Copy-Item -Force $stgComposePath $releaseComposePath
Move-Item -Force $stgEnvPath $curEnvPath
Move-Item -Force $stgComposePath $curComposePath
Protect-ReleasePath -TargetPath $releaseRecordPath
Protect-ReleasePath -TargetPath $releaseComposePath
Protect-ReleasePath -TargetPath $curEnvPath
Protect-ReleasePath -TargetPath $curComposePath
Write-Host "Staged deployment of immutable release $ImageTag succeeded and promoted."
