$ErrorActionPreference = "Stop"

$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$runtime = Join-Path $PSScriptRoot ".runtime"
$logs = Join-Path $runtime "logs"
$rcasterExe = Join-Path $root "target\release\rcaster.exe"
$clusterConfig = Join-Path $runtime "caster-cluster.json"
$standaloneConfig = Join-Path $runtime "caster.json"
$standalonePidFile = Join-Path $runtime "rcaster.pid"
$clusterPidFile = Join-Path $runtime "cluster-rcaster.pid"
$nginxRoot = Join-Path $root ".tools\windows\nginx-1.28.0"
$nginxExe = Join-Path $nginxRoot "nginx.exe"
$nginxConfig = Join-Path $PSScriptRoot "nginx.conf"

New-Item -ItemType Directory -Force -Path $logs | Out-Null
& (Join-Path $PSScriptRoot "start-cluster-link.ps1")

if (Test-Path -LiteralPath $clusterPidFile) {
    $existingClusterPid = [int](Get-Content -LiteralPath $clusterPidFile -Raw)
    $existingCluster = Get-Process -Id $existingClusterPid -ErrorAction SilentlyContinue
    if ($existingCluster -and $existingCluster.ProcessName -eq "rcaster") {
        Write-Host "Cluster edge is already running (PID $existingClusterPid)"
        exit 0
    }
}

if (Test-Path -LiteralPath $standalonePidFile) {
    $standalonePid = [int](Get-Content -LiteralPath $standalonePidFile -Raw)
    $standalone = Get-Process -Id $standalonePid -ErrorAction SilentlyContinue
    if ($standalone -and $standalone.ProcessName -eq "rcaster") {
        Stop-Process -Id $standalonePid
        $standalone.WaitForExit(10000) | Out-Null
    }
}

# Only switch ports after the old instance has released them.
$clusterOut = Join-Path $logs "rcaster-cluster.out.log"
$clusterErr = Join-Path $logs "rcaster-cluster.err.log"
$cluster = Start-Process -FilePath $rcasterExe `
    -ArgumentList @("serve", "--config", $clusterConfig) `
    -WorkingDirectory $runtime `
    -WindowStyle Hidden `
    -RedirectStandardOutput $clusterOut `
    -RedirectStandardError $clusterErr `
    -PassThru
Set-Content -LiteralPath $clusterPidFile -Value $cluster.Id

$ready = $false
for ($i = 0; $i -lt 40; $i++) {
    Start-Sleep -Milliseconds 500
    if ($cluster.HasExited) {
        break
    }
    try {
        $response = Invoke-WebRequest -UseBasicParsing `
            "http://127.0.0.1:9100/health/ready" `
            -TimeoutSec 1
        if ($response.StatusCode -eq 200 -and $response.Content -match "ready") {
            $ready = $true
            break
        }
    } catch {}
}

if (-not $ready) {
    if (-not $cluster.HasExited) {
        Stop-Process -Id $cluster.Id
    }
    $rollback = Start-Process -FilePath $rcasterExe `
        -ArgumentList @("serve", "--config", $standaloneConfig) `
        -WorkingDirectory $runtime `
        -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $logs "rcaster.out.log") `
        -RedirectStandardError (Join-Path $logs "rcaster.err.log") `
        -PassThru
    Set-Content -LiteralPath $standalonePidFile -Value $rollback.Id
    Get-Content -Tail 80 -LiteralPath $clusterErr -ErrorAction SilentlyContinue
    throw "Cluster mode failed to become ready; standalone service was restored"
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

Write-Host "Cluster edge: http://127.0.0.1/"
Write-Host "Cluster PID: $($cluster.Id)"
Write-Host "Config: $clusterConfig"
