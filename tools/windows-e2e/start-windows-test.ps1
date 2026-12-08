$ErrorActionPreference = "Stop"

$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$runtime = Join-Path $PSScriptRoot ".runtime"
$logs = Join-Path $runtime "logs"
$temp = Join-Path $runtime "temp"
$nginxRoot = Join-Path $root ".tools\windows\nginx-1.28.0"
$nginxExe = Join-Path $nginxRoot "nginx.exe"
$nginxConfig = Join-Path $PSScriptRoot "nginx.conf"
$rcasterExe = Join-Path $root "target\release\rcaster.exe"
$accountsInput = Join-Path $root "examples\standalone.accounts.json"
$configPath = Join-Path $runtime "caster.json"
$databasePath = Join-Path $runtime "accounts.redb"

New-Item -ItemType Directory -Force -Path $runtime, $logs, $temp | Out-Null
foreach ($name in @("client_body", "proxy", "fastcgi", "uwsgi", "scgi")) {
    New-Item -ItemType Directory -Force -Path (Join-Path $temp $name) | Out-Null
}

$config = [ordered]@{
    bind = "0.0.0.0:2101"
    health_bind = "127.0.0.1:9100"
    admin_plain_bind = "127.0.0.1:5758"
    public_plain_bind = "127.0.0.1:8443"
    account_db = $databasePath
    audit_log = (Join-Path $runtime "audit.jsonl")
    history_db = (Join-Path $runtime "history.redb")
    client_auth_required = $true
    client_auth_require_tls = $false
    source_auth_require_tls = $false
    head_timeout_ms = 10000
    http_proxy = [ordered]@{
        trusted_cidrs = @("127.0.0.1/32", "::1/128")
    }
}
$configJson = $config | ConvertTo-Json -Depth 8
[System.IO.File]::WriteAllText(
    $configPath,
    $configJson,
    (New-Object System.Text.UTF8Encoding($false))
)

if (-not (Test-Path -LiteralPath $databasePath)) {
    & $rcasterExe import-accounts --database $databasePath --input $accountsInput
    if ($LASTEXITCODE -ne 0) {
        throw "failed to import standalone accounts"
    }
}

$rcasterOut = Join-Path $logs "rcaster.out.log"
$rcasterErr = Join-Path $logs "rcaster.err.log"
$rcaster = Start-Process -FilePath $rcasterExe `
    -ArgumentList @("serve", "--config", $configPath) `
    -WorkingDirectory $runtime `
    -WindowStyle Hidden `
    -RedirectStandardOutput $rcasterOut `
    -RedirectStandardError $rcasterErr `
    -PassThru
Set-Content -LiteralPath (Join-Path $runtime "rcaster.pid") -Value $rcaster.Id

for ($i = 0; $i -lt 40; $i++) {
    try {
        Invoke-WebRequest -UseBasicParsing "http://127.0.0.1:9100/health/ready" -TimeoutSec 1 | Out-Null
        break
    } catch {
        Start-Sleep -Milliseconds 250
    }
}

$prefix = "$runtime\"
& $nginxExe -t -p $prefix -c $nginxConfig
if ($LASTEXITCODE -ne 0) {
    throw "nginx configuration test failed"
}
Start-Process -FilePath $nginxExe `
    -ArgumentList @("-p", $prefix, "-c", $nginxConfig) `
    -WindowStyle Hidden | Out-Null

for ($i = 0; $i -lt 40; $i++) {
    try {
        $response = Invoke-WebRequest -UseBasicParsing "http://127.0.0.1/" -TimeoutSec 1
        if ($response.StatusCode -eq 200) {
            break
        }
    } catch {
        Start-Sleep -Milliseconds 250
    }
}

Write-Host "RCaster: http://127.0.0.1/"
Write-Host "RCaster PID: $($rcaster.Id)"
Write-Host "Runtime: $runtime"
