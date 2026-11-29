#!/usr/bin/env bash
set -u

output=$1
duration_s=$2
deadline=$(( $(date +%s) + duration_s ))
pid=$(systemctl show rcaster -p MainPID --value)
clock_ticks=$(getconf CLK_TCK)
previous_ticks=""
previous_ns=""

while [ "$(date +%s)" -lt "$deadline" ]; do
    now_ns=$(date +%s%N)
    ticks=$(awk '{print $14 + $15}' "/proc/$pid/stat" 2>/dev/null || echo 0)
    cpu_percent=0
    if [ -n "$previous_ticks" ] && [ "$now_ns" -gt "$previous_ns" ]; then
        cpu_percent=$(awk \
            -v ticks="$ticks" \
            -v previous="$previous_ticks" \
            -v ticks_per_s="$clock_ticks" \
            -v elapsed_ns="$((now_ns - previous_ns))" \
            'BEGIN { if (elapsed_ns > 0) printf "%.2f", 100 * (ticks - previous) * 1000000000 / ticks_per_s / elapsed_ns; else print "0" }')
    fi
    previous_ticks=$ticks
    previous_ns=$now_ns

    rss_kb=$(awk '/VmRSS:/ {print $2}' "/proc/$pid/status" 2>/dev/null || echo 0)
    load=$(awk '{print $1}' /proc/loadavg)
    mem_total_kb=$(awk '/MemTotal:/ {print $2}' /proc/meminfo)
    mem_available_kb=$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)
    ntrip_connections=$(ss -H -tan state established '( sport = :2101 )' 2>/dev/null | wc -l)
    relay_connections=$(ss -H -tan state established '( sport = :12102 )' 2>/dev/null | wc -l)
    metrics=$(curl -fsS --max-time 2 http://127.0.0.1:9100/metrics 2>/dev/null || true)
    values=$(printf '%s\n' "$metrics" | awk '
        $1 == "rcaster_ready" { ready = $2 }
        $1 == "rcaster_active_sources" { active_sources = $2 }
        $1 == "rcaster_subscribers" { subscribers = $2 }
        $1 == "rcaster_sessions" { sessions = $2 }
        $1 == "rcaster_relays" { relays = $2 }
        $1 == "rcaster_connections" { listener_connections = $2 }
        $1 == "rcaster_source_bytes_total" { source_bytes = $2 }
        $1 == "rcaster_source_packets_total" { source_packets = $2 }
        $1 == "rcaster_etcd_watch_recoveries_total" { watch_recoveries = $2 }
        $1 == "rcaster_etcd_watch_lag_revisions" { watch_lag = $2 }
        END {
            printf "%.0f %.0f %.0f %.0f %.0f %.0f %.0f %.0f %.0f %.0f", \
                ready, active_sources, subscribers, sessions, relays, listener_connections, \
                source_bytes, source_packets, watch_recoveries, watch_lag
        }')
    read -r ready active_sources subscribers sessions relays listener_connections source_bytes source_packets watch_recoveries watch_lag <<< "$values"
    jq -nc \
        --arg timestamp "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        --arg host "$(hostname)" \
        --argjson pid "$pid" \
        --argjson cpu_percent "$cpu_percent" \
        --argjson rss_kb "$rss_kb" \
        --argjson load1 "$load" \
        --argjson mem_total_kb "$mem_total_kb" \
        --argjson mem_available_kb "$mem_available_kb" \
        --argjson ntrip_connections "$ntrip_connections" \
        --argjson relay_connections "$relay_connections" \
        --argjson ready "$ready" \
        --argjson active_sources "$active_sources" \
        --argjson subscribers "$subscribers" \
        --argjson sessions "$sessions" \
        --argjson relays "$relays" \
        --argjson listener_connections "$listener_connections" \
        --argjson source_bytes "$source_bytes" \
        --argjson source_packets "$source_packets" \
        --argjson watch_recoveries "$watch_recoveries" \
        --argjson watch_lag "$watch_lag" \
        '{timestamp:$timestamp,host:$host,pid:$pid,cpu_percent:$cpu_percent,rss_kb:$rss_kb,load1:$load1,mem_total_kb:$mem_total_kb,mem_available_kb:$mem_available_kb,ntrip_established:$ntrip_connections,relay_established:$relay_connections,ready:$ready,active_sources:$active_sources,subscribers:$subscribers,sessions:$sessions,relays:$relays,listener_connections:$listener_connections,source_bytes:$source_bytes,source_packets:$source_packets,watch_recoveries:$watch_recoveries,watch_lag:$watch_lag}' \
        >> "$output"
    sleep 1
done
printf '{"event":"finished","timestamp":"%s","host":"%s"}\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$(hostname)" >> "$output"
