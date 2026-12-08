$ErrorActionPreference = "Stop"

$runtime = Join-Path $PSScriptRoot ".runtime"
$pidFile = Join-Path $runtime "cluster-link.pid"
$logFile = Join-Path $runtime "cluster-link.log"

New-Item -ItemType Directory -Force -Path $runtime | Out-Null
if (Test-Path -LiteralPath $pidFile) {
    $oldPid = [int](Get-Content -LiteralPath $pidFile -Raw)
    $oldProcess = Get-Process -Id $oldPid -ErrorAction SilentlyContinue
    if ($oldProcess -and $oldProcess.ProcessName -eq "ssh") {
        Write-Host "Cluster link is already running (PID $oldPid)"
        exit 0
    }
}

$arguments = @(
    "-N",
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=8",
    "-o", "ExitOnForwardFailure=yes",
    "-o", "ServerAliveInterval=15",
    "-o", "ServerAliveCountMax=3",
    "-L", "32379:127.0.0.1:32379",
    "-L", "42379:127.0.0.1:42379",
    "-L", "52379:127.0.0.1:52379",
    "-L", "7443:127.0.0.1:7443",
    "-L", "7444:127.0.0.1:7444",
    "-L", "5757:127.0.0.1:5757",
    "-R", "42108:127.0.0.1:22108",
    "root@101.33.212.76"
)

$process = Start-Process -FilePath "ssh.exe" `
    -ArgumentList $arguments `
    -WindowStyle Hidden `
    -RedirectStandardError $logFile `
    -PassThru
Set-Content -LiteralPath $pidFile -Value $process.Id
Start-Sleep -Seconds 1
if ($process.HasExited) {
    throw "Cluster link failed; inspect $logFile"
}
Write-Host "Cluster link started (PID $($process.Id))"
