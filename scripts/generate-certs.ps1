[CmdletBinding()]
param(
    [string]$OutDir = "infra/certificates/generated",
    [ValidateSet("all", "ca", "arbiter", "tollgate-1", "tollgate-2", "tollgate-3", "tollgate-sidecar", "prometheus")]
    [string]$Target = "all",
    [int]$Days = 365,
    [int]$CaDays = 3650
)

$ErrorActionPreference = "Stop"

$OpenSslBin = $null
$cmd = Get-Command openssl -ErrorAction SilentlyContinue
if ($cmd) {
    $OpenSslBin = $cmd.Source
} elseif (Test-Path "C:\Program Files\Git\usr\bin\openssl.exe") {
    $OpenSslBin = "C:\Program Files\Git\usr\bin\openssl.exe"
} else {
    throw "openssl CLI not found on PATH or at C:\Program Files\Git\usr\bin\openssl.exe."
}

$caPrivDir = Join-Path $OutDir "ca-private"
$caPubDir = Join-Path $OutDir "ca"
$svcRootDir = Join-Path $OutDir "services"
New-Item -ItemType Directory -Force -Path $caPrivDir, $caPubDir, $svcRootDir | Out-Null

function Protect-PrivateAcl {
    param([string]$PathToLock)
    $currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
    $admins = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::BuiltinAdministratorsSid, $null)
    $system = New-Object System.Security.Principal.SecurityIdentifier([System.Security.Principal.WellKnownSidType]::LocalSystemSid, $null)
    $isDir = Test-Path -LiteralPath $PathToLock -PathType Container
    $item = Get-Item -LiteralPath $PathToLock
    $acl = $item.GetAccessControl([System.Security.AccessControl.AccessControlSections]::Access)
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($existing in @($acl.Access)) {
        $null = $acl.RemoveAccessRule($existing)
    }
    $inherit = if ($isDir) {
        [System.Security.AccessControl.InheritanceFlags]"ContainerInherit,ObjectInherit"
    } else {
        [System.Security.AccessControl.InheritanceFlags]::None
    }
    $prop = [System.Security.AccessControl.PropagationFlags]::None
    foreach ($sid in @($currentUser, $admins, $system)) {
        $rule = New-Object System.Security.AccessControl.FileSystemAccessRule($sid, [System.Security.AccessControl.FileSystemRights]::FullControl, $inherit, $prop, [System.Security.AccessControl.AccessControlType]::Allow)
        $acl.AddAccessRule($rule)
    }
    if ($isDir) {
        [System.IO.Directory]::SetAccessControl($item.FullName, $acl)
    } else {
        [System.IO.File]::SetAccessControl($item.FullName, $acl)
    }
}

Protect-PrivateAcl -PathToLock $caPrivDir

$caCrt = Join-Path $caPubDir "ca.crt"
$caKey = Join-Path $caPrivDir "ca.key"

function Invoke-OpenSSL {
    param([string[]]$SslArgs)
    $prevEnv = $env:MSYS_NO_PATHCONV
    $env:MSYS_NO_PATHCONV = "1"
    try {
        & $OpenSslBin @SslArgs
        if ($LASTEXITCODE -ne 0) {
            throw "openssl failed with exit code $LASTEXITCODE : $($SslArgs -join ' ')"
        }
    } finally {
        $env:MSYS_NO_PATHCONV = $prevEnv
    }
}

if ((-not (Test-Path $caCrt)) -or (-not (Test-Path $caKey)) -or ($Target -eq "ca")) {
    Write-Host "Generating Sentinel Root CA in $caPrivDir / $caPubDir..."
    $caEcKey = Join-Path $caPrivDir "ca.ec.key"
    Invoke-OpenSSL @("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", $caEcKey)
    Invoke-OpenSSL @("pkcs8", "-topk8", "-nocrypt", "-in", $caEcKey, "-out", $caKey)
    Remove-Item -Force $caEcKey
    Protect-PrivateAcl -PathToLock $caKey
    Invoke-OpenSSL @(
        "req", "-x509", "-new", "-nodes", "-key", $caKey, "-sha256", "-days", "$CaDays",
        "-subj", "/O=Sentinel/OU=Security/CN=Sentinel-Root-CA",
        "-addext", "basicConstraints=critical,CA:TRUE,pathlen:1",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-out", $caCrt
    )
}

function New-LeafCert {
    param([string]$Name, [string]$SpiffeUri, [string]$DnsNames)
    Write-Host "Issuing isolated mTLS certificate for $Name ($SpiffeUri)..."
    $svcDir = Join-Path $svcRootDir $Name
    New-Item -ItemType Directory -Force -Path $svcDir | Out-Null

    $extCfg = Join-Path $caPrivDir "$Name.ext"
    @(
        "basicConstraints = CA:FALSE",
        "keyUsage = critical, digitalSignature, keyEncipherment",
        "extendedKeyUsage = serverAuth, clientAuth",
        "subjectAltName = ${DnsNames},URI:${SpiffeUri}"
    ) | Set-Content -Path $extCfg -Encoding Ascii

    $ecKey = Join-Path $caPrivDir "$Name.ec.key"
    $csr = Join-Path $caPrivDir "$Name.csr"
    $keyTmp = Join-Path $svcDir "tls.key.new"
    $crtTmp = Join-Path $svcDir "tls.crt.new"
    $finalKey = Join-Path $svcDir "tls.key"
    $finalCrt = Join-Path $svcDir "tls.crt"

    Invoke-OpenSSL @("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", $ecKey)
    Invoke-OpenSSL @("pkcs8", "-topk8", "-nocrypt", "-in", $ecKey, "-out", $keyTmp)
    Remove-Item -Force $ecKey
    Protect-PrivateAcl -PathToLock $keyTmp

    Invoke-OpenSSL @("req", "-new", "-key", $keyTmp, "-subj", "/O=Sentinel/CN=$Name", "-out", $csr)
    Invoke-OpenSSL @("x509", "-req", "-in", $csr, "-CA", $caCrt, "-CAkey", $caKey, "-CAcreateserial", "-out", $crtTmp, "-days", "$Days", "-sha256", "-extfile", $extCfg)
    Remove-Item -Force $csr, $extCfg

    Move-Item -Force $keyTmp $finalKey
    Move-Item -Force $crtTmp $finalCrt
    Protect-PrivateAcl -PathToLock $finalKey
}

$targets = switch ($Target) {
    { $_ -in "all", "ca" } { @("arbiter", "tollgate-1", "tollgate-2", "tollgate-3", "tollgate-sidecar", "prometheus") }
    default { @($Target) }
}

foreach ($t in $targets) {
    $spiffe = switch ($t) {
        "arbiter" { "spiffe://sentinel/control-plane/arbiter" }
        "prometheus" { "spiffe://sentinel/monitoring/prometheus" }
        default { "spiffe://sentinel/gateway/$t" }
    }
    New-LeafCert -Name $t -SpiffeUri $spiffe -DnsNames "DNS:$t,DNS:localhost,IP:127.0.0.1"
    if ($t -eq "prometheus" -and $env:SENTINEL_METRICS_PASSWORD) {
        $pwPath = Join-Path (Join-Path $svcRootDir "prometheus") "metrics.password"
        [System.IO.File]::WriteAllText($pwPath, $env:SENTINEL_METRICS_PASSWORD, [System.Text.UTF8Encoding]::new($false))
        Protect-PrivateAcl -PathToLock $pwPath
    }
}

Write-Host "Generated isolated mTLS certificates under $OutDir (CA private key isolated in $caPrivDir)"
