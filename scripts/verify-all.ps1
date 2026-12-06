$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
Push-Location $RootDir
try {
    Write-Host "[1/4] Verifying repository layout..."
    & "$PSScriptRoot\verify-layout.ps1"

    Write-Host "[2/4] Linting protobuf contracts..."
    Push-Location (Join-Path $RootDir "proto")
    try {
        & buf lint
        if ($LASTEXITCODE -ne 0) { throw "buf lint failed ($LASTEXITCODE)" }
    } finally { Pop-Location }

    Write-Host "[3/4] Running Arbiter spotlessCheck and unit tests..."
    Push-Location (Join-Path $RootDir "arbiter")
    try {
        & .\gradlew.bat spotlessCheck test --no-daemon
        if ($LASTEXITCODE -ne 0) { throw "Gradle test/spotlessCheck failed ($LASTEXITCODE)" }
    } finally { Pop-Location }

    Write-Host "[4/4] Running Tollgate go vet and tests across all modules..."
    Push-Location (Join-Path $RootDir "tollgate")
    try {
        & go vet ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
        if ($LASTEXITCODE -ne 0) { throw "go vet failed ($LASTEXITCODE)" }
        & go test -count=1 ./tokenbucket/... ./sidecar/... ./gateway/... ./gossip/... ./testserver/... ./gen/...
        if ($LASTEXITCODE -ne 0) { throw "go test failed ($LASTEXITCODE)" }
    } finally { Pop-Location }

    Write-Host "Verification suite passed cleanly."
} finally {
    Pop-Location
}
