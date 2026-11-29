param(
    [Parameter(Mandatory = $true)]
    [string]$Output,
    [Parameter(Mandatory = $true)]
    [int]$DurationSeconds,
    [string]$PidFile = (Join-Path $PSScriptRoot ".runtime\production-edge\rcaster.pid")
)

$ErrorActionPreference = "Stop"
$rcasterPid = [int](Get-Content -LiteralPath $PidFile -Raw)
$previousCpu = $null
$previousAt = $null
$deadline = (Get-Date).AddSeconds($DurationSeconds)

while ((Get-Date) -lt $deadline) {
    $process = Get-Process -Id $rcasterPid -ErrorAction SilentlyContinue
    if (-not $process) {
        break
    }
    $now = Get-Date
    $cpuSeconds = $process.TotalProcessorTime.TotalSeconds
    $cpuPercent = 0
    if ($null -ne $previousCpu) {
        $elapsed = ($now - $previousAt).TotalSeconds
        if ($elapsed -gt 0) {
            $cpuPercent = 100 * ($cpuSeconds - $previousCpu) / $elapsed
        }
    }
    $previousCpu = $cpuSeconds
    $previousAt = $now
    $metrics = @{}
    try {
        $text = (Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:9100/metrics" -TimeoutSec 2).Content
        foreach ($name in @(
            "rcaster_ready",
            "rcaster_active_sources",
            "rcaster_subscribers",
            "rcaster_sessions",
            "rcaster_relays",
            "rcaster_connections",
            "rcaster_source_bytes_total",
            "rcaster_source_packets_total",
            "rcaster_etcd_watch_recoveries_total",
            "rcaster_etcd_watch_lag_revisions"
        )) {
            $match = [regex]::Match($text, "(?m)^$([regex]::Escape($name))\s+([^\r\n]+)")
            if ($match.Success) {
                $metrics[$name] = $match.Groups[1].Value.Trim()
            }
        }
    } catch {}
    $listeners = Get-NetTCPConnection -State Established -ErrorAction SilentlyContinue
    [pscustomobject]@{
        timestamp = $now.ToUniversalTime().ToString("o")
        host = "edge-win"
        pid = $rcasterPid
        cpu_percent = [math]::Round($cpuPercent, 2)
        working_set_kb = [math]::Round($process.WorkingSet64 / 1KB, 0)
        ntrip_established = @($listeners | Where-Object { $_.LocalPort -eq 2101 -or $_.RemotePort -eq 2101 }).Count
        relay_established = @($listeners | Where-Object { $_.LocalPort -eq 12102 -or $_.RemotePort -eq 12102 }).Count
        ready = $metrics["rcaster_ready"]
        active_sources = $metrics["rcaster_active_sources"]
        subscribers = $metrics["rcaster_subscribers"]
        sessions = $metrics["rcaster_sessions"]
        relays = $metrics["rcaster_relays"]
        listener_connections = $metrics["rcaster_connections"]
        source_bytes = $metrics["rcaster_source_bytes_total"]
        source_packets = $metrics["rcaster_source_packets_total"]
        watch_recoveries = $metrics["rcaster_etcd_watch_recoveries_total"]
        watch_lag = $metrics["rcaster_etcd_watch_lag_revisions"]
    } | ConvertTo-Json -Compress | Add-Content -LiteralPath $Output -Encoding utf8
    Start-Sleep -Seconds 1
}

@{ event = "finished"; timestamp = (Get-Date).ToUniversalTime().ToString("o"); host = "edge-win" } |
    ConvertTo-Json -Compress |
    Add-Content -LiteralPath $Output -Encoding utf8
