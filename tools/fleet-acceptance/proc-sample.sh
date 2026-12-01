#!/bin/sh
# Snapshot one Linux process before or after an acceptance run.
set -eu
pid=${1-}
case "$pid" in ''|*[!0-9]*) echo "usage: $0 PID" >&2; exit 2 ;; esac
awk -v pid="$pid" -v hz="$(getconf CLK_TCK)" '
    FNR == NR {
        # Strip pid (comm); comm can contain spaces and closing parentheses.
        sub(/^.*\) /, "")
        cpu = ($12 + $13) / hz
        started = $20
        next
    }
    $1 == "VmHWM:" { rss = $2 }
    END {
        if (!started || !rss) exit 1
        printf "{\"pid\":%s,\"start_ticks\":%s,\"cpu_s\":%.6f,\"peak_rss_KiB\":%s}\n", pid, started, cpu, rss
    }
' "/proc/$pid/stat" "/proc/$pid/status"
