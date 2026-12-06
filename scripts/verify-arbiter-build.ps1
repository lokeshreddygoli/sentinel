# Verifies Arbiter Gradle multi-module build and Spotless checks.
$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent $PSScriptRoot
$Arbiter = Join-Path $Root "arbiter"
Set-Location $Arbiter

if (-not (Test-Path ".\gradlew.bat")) {
    Write-Error "Gradle wrapper missing at $Arbiter"
}

Write-Host "Running Arbiter Gradle build..."
& .\gradlew.bat build --no-daemon
if ($LASTEXITCODE -ne 0) {
    Write-Error "Arbiter Gradle build failed with exit code $LASTEXITCODE"
}

Write-Host "Arbiter build verification passed."
