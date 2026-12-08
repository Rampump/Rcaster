$ErrorActionPreference = "Stop"

$runtime = Join-Path $PSScriptRoot ".runtime"
$pidFile = Join-Path $runtime "rcaster.pid"
if (Test-Path -LiteralPath $pidFile) {
    $rcasterPid = [int](Get-Content -LiteralPath $pidFile -Raw)
    $process = Get-Process -Id $rcasterPid -ErrorAction SilentlyContinue
    if ($process -and $process.ProcessName -eq "rcaster") {
        Stop-Process -Id $rcasterPid
        $process.WaitForExit(5000)
    }
}

$nginxRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..\.tools\windows\nginx-1.28.0")).Path
$nginxExe = Join-Path $nginxRoot "nginx.exe"
$nginxConfig = Join-Path $PSScriptRoot "nginx.conf"
if (Test-Path -LiteralPath $nginxExe) {
    & $nginxExe -s stop -p "$runtime\" -c $nginxConfig 2>$null
}

Remove-Item -LiteralPath $pidFile -Force -ErrorAction SilentlyContinue
Write-Host "Windows test environment stopped"
