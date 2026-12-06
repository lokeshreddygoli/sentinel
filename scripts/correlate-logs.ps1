[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$Query,
    [string]$ComposeFile = "infra/docker-compose/docker-compose.yml",
    [string]$Since = "15m",
    [string[]]$LogFiles = @()
)

$ErrorActionPreference = "Stop"

if ($LogFiles.Count -gt 0) {
    foreach ($file in $LogFiles) {
        if (-not (Test-Path $file)) { continue }
        Get-Content -Path $file | Where-Object { $_ -like "*$Query*" } | ForEach-Object { Write-Output $_ }
    }
    return
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "docker CLI not found and no -LogFiles supplied."
}

$services = @("arbiter", "tollgate-1", "tollgate-2", "tollgate-3")
$lines = & docker compose -f $ComposeFile logs --since $Since --no-color @services 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "Failed to collect docker compose logs: $lines"
}
$matched = $lines | Where-Object { $_ -like "*$Query*" }
if (-not $matched) {
    Write-Host "No log lines matched '$Query' in the last $Since."
} else {
    $matched | ForEach-Object { Write-Output $_ }
}
