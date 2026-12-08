param(
    [switch]$ConfigOnly
)

$ErrorActionPreference = "Stop"

$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$runtime = Join-Path $PSScriptRoot ".runtime\production-edge"
$logs = Join-Path $runtime "logs"
$pki = Join-Path $runtime "pki"
$configPath = Join-Path $runtime "caster.json"
$pidFile = Join-Path $runtime "rcaster.pid"
$rcasterExe = Join-Path $root "target\release\rcaster.exe"
$nginxRoot = Join-Path $root ".tools\windows\nginx-1.28.0"
$nginxExe = Join-Path $nginxRoot "nginx.exe"
$nginxConfig = Join-Path $PSScriptRoot "nginx.conf"

$temp = Join-Path $runtime "temp"
New-Item -ItemType Directory -Force -Path $runtime, $logs, $temp, (Join-Path $pki "trust"), (Join-Path $pki "node") | Out-Null
foreach ($name in @("client_body", "proxy", "fastcgi", "uwsgi", "scgi")) {
    New-Item -ItemType Directory -Force -Path (Join-Path $temp $name) | Out-Null
}

$trustBundle = Join-Path $pki "trust\trust-bundle.pem"
$rootPin = Join-Path $pki "pin-root.txt"
if (-not (Test-Path -LiteralPath $trustBundle) -or -not (Test-Path -LiteralPath $rootPin)) {
    throw "Install the cluster trust bundle and root pin under $pki before starting"
}

$config = [ordered]@{
    bind = "0.0.0.0:2101"
    health_bind = "127.0.0.1:9100"
    admin_plain_bind = "127.0.0.1:5758"
    public_plain_bind = "127.0.0.1:8443"
    account_db = (Join-Path $runtime "accounts.redb")
    audit_log = (Join-Path $runtime "audit.jsonl")
    history_db = (Join-Path $runtime "history.redb")
    client_auth_required = $true
    client_auth_require_tls = $false
    source_auth_require_tls = $false
    head_timeout_ms = 10000
    http_proxy = [ordered]@{
        trusted_cidrs = @("127.0.0.1/32", "::1/128")
    }
    pki = [ordered]@{
        role = "edge"
        cluster_id = "production"
        caster_id = "edge-win"
        identity_dir = (Join-Path $pki "node")
        trust_bundle = $trustBundle
        root_pin_file = $rootPin
        service_token_file = (Join-Path $pki "service-token")
        hostnames = @("edge-win.rcaster.internal")
        ips = @("192.168.1.8", "155.94.172.90")
        issuer = [ordered]@{
            enabled = $false
        }
        enrollment = [ordered]@{
            urls = @(
                "https://101.33.212.76",
                "https://139.199.14.2",
                "https://134.175.139.223"
            )
            require_approval = $true
            pending_ttl_s = 1800
        }
        renew = [ordered]@{
            urls = @(
                "https://101.33.212.76:7444",
                "https://139.199.14.2:7444",
                "https://134.175.139.223:7444"
            )
            lead_days = 30
            jitter_s = 3600
        }
    }
    cluster = [ordered]@{
        etcd_endpoints = @(
            "https://101.33.212.76:2379",
            "https://139.199.14.2:2379",
            "https://134.175.139.223:2379"
        )
        cluster_id = "production"
        caster_id = "edge-win"
        runtime_epoch = "edge-win-20261129-01"
        relay_endpoint = "192.168.1.8:12102"
        relay_bind = "0.0.0.0:12102"
        coordinator_endpoints = @(
            "https://101.33.212.76:5757",
            "https://139.199.14.2:5757",
            "https://134.175.139.223:5757"
        )
        lease_ttl_s = 30
    }
}

[System.IO.File]::WriteAllText(
    $configPath,
    ($config | ConvertTo-Json -Depth 12),
    (New-Object System.Text.UTF8Encoding($false))
)
if ($ConfigOnly) {
    Write-Host "Configuration written: $configPath"
    exit 0
}

if (Test-Path -LiteralPath $pidFile) {
    $oldPid = [int](Get-Content -LiteralPath $pidFile -Raw)
    $oldProcess = Get-Process -Id $oldPid -ErrorAction SilentlyContinue
    if ($oldProcess -and $oldProcess.ProcessName -eq "rcaster") {
        Stop-Process -Id $oldPid
        $oldProcess.WaitForExit(10000) | Out-Null
    }
}

$outLog = Join-Path $logs "rcaster.out.log"
$errLog = Join-Path $logs "rcaster.err.log"
$process = Start-Process -FilePath $rcasterExe `
    -ArgumentList @("serve", "--config", $configPath) `
    -WorkingDirectory $runtime `
    -WindowStyle Hidden `
    -RedirectStandardOutput $outLog `
    -RedirectStandardError $errLog `
    -PassThru
Set-Content -LiteralPath $pidFile -Value $process.Id

$ready = $false
for ($i = 0; $i -lt 40; $i++) {
    Start-Sleep -Milliseconds 500
    if ($process.HasExited) {
        break
    }
    try {
        $response = Invoke-WebRequest -UseBasicParsing "http://127.0.0.1:9100/health/ready" -TimeoutSec 1
        if ($response.StatusCode -eq 200 -and $response.Content -match "ready") {
            $ready = $true
            break
        }
    } catch {}
}

if (-not $ready) {
    if (-not $process.HasExited) {
        Stop-Process -Id $process.Id
    }
    Get-Content -Tail 80 -LiteralPath $errLog -ErrorAction SilentlyContinue
    throw "Windows edge did not become ready"
}

if (-not (Get-NetTCPConnection -LocalPort 80 -State Listen -ErrorAction SilentlyContinue)) {
    & $nginxExe -t -p "$runtime\" -c $nginxConfig
    if ($LASTEXITCODE -ne 0) {
        throw "nginx configuration test failed"
    }
    Start-Process -FilePath $nginxExe `
        -ArgumentList @("-p", "$runtime\", "-c", $nginxConfig) `
        -WindowStyle Hidden | Out-Null
}

Write-Host "Windows production edge: http://127.0.0.1/"
Write-Host "RCaster PID: $($process.Id)"
Write-Host "Config: $configPath"
