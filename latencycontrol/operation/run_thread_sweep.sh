#!/usr/bin/env bash

set -euo pipefail

THREADCOUNTS_STRING="${THREADCOUNTS:-8 16 32 64 128}"
THINKTIME_MS="${1:-0}"
OPS_PER_THREAD="${2:-1000}"
OUTPUT_CSV="${3:-thread_sweep_summary.csv}"

. "$HOME/.cargo/env"

printf 'threadcount,total_ops,avg_latency_us,active_intervals,max_interval_iops\n' > "$OUTPUT_CSV"

for threadcount in $THREADCOUNTS_STRING; do
  log_file="$(mktemp)"

  echo "Running threadcount=${threadcount} thinktime_ms=${THINKTIME_MS} ops_per_thread=${OPS_PER_THREAD}" >&2
  cargo run -- "$THINKTIME_MS" "$threadcount" "$OPS_PER_THREAD" | tee "$log_file"

  awk -F'[ =]+' -v threadcount="$threadcount" '
    /threadcount=/ && /iops=/ && /latency_us=/ {
      for (i = 1; i <= NF; i++) {
        if ($i == "iops") {
          iops = $(i + 1) + 0
        }
        if ($i == "latency_us") {
          latency = $(i + 1) + 0
        }
      }

      if (iops > 0) {
        total_ops += iops
        weighted_latency_us += iops * latency
        active_intervals += 1
        if (iops > max_interval_iops) {
          max_interval_iops = iops
        }
      }
    }
    END {
      avg_latency_us = total_ops == 0 ? 0 : weighted_latency_us / total_ops
      printf "%s,%d,%.2f,%d,%d\n", threadcount, total_ops, avg_latency_us, active_intervals, max_interval_iops
    }
  ' "$log_file" >> "$OUTPUT_CSV"

  rm -f "$log_file"
done

echo "Wrote $OUTPUT_CSV" >&2
