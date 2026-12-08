$ErrorActionPreference = "Stop"

$runtime = Join-Path $PSScriptRoot ".runtime"
$pidFile = Join-Path $runtime "cluster-link.pid"
if (Test-Path -LiteralPath $pidFile) {
    $clusterPid = [int](Get-Content -LiteralPath $pidFile -Raw)
    $process = Get-Process -Id $clusterPid -ErrorAction SilentlyContinue
    if ($process -and $process.ProcessName -eq "ssh") {
        Stop-Process -Id $clusterPid
        $process.WaitForExit(5000)
    }
}
Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
Write-Host "Cluster link stopped"
