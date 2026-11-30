#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/process.sh
status=0
for service in agent-worker gateway tool-server mock-0 mock-1 gray-1 gpu-0 gpu-1 redis; do
  managed_stop "$service" || status=1
done
pg_dir="${PREFIXMESH_PG_DATA:-/var/lib/postgresql/prefixmesh}"
if [[ -f "$pg_dir/PG_VERSION" ]] && (cd / && runuser -u postgres -- "$(pg_config --bindir)/pg_ctl" -D "$pg_dir" status >/dev/null); then
  (cd / && runuser -u postgres -- "$(pg_config --bindir)/pg_ctl" -D "$pg_dir" -m fast -w stop) || status=1
fi
if command -v nvidia-smi >/dev/null && [[ -c /dev/nvidiactl ]]; then
  if [[ -s results/gpu_memory_baseline.csv ]]; then
    released=0
    for _ in $(seq 1 30); do
      if nvidia-smi --query-gpu=index,memory.used --format=csv,noheader,nounits > results/gpu_memory_after.csv &&
         awk -F, 'NR==FNR {baseline[$1]=$2+0; next} $1 in baseline && $1~/^[01]$/ {checked++; if ($2+0>baseline[$1]+16) excess=1} END {exit excess || checked!=2}' \
         results/gpu_memory_baseline.csv results/gpu_memory_after.csv; then
        released=1
        break
      fi
      sleep 1
    done
    if (( ! released )); then
      echo 'GPU memory remains above the recorded pre-run baseline.' >&2
      status=1
    fi
  fi
  nvidia-smi --query-gpu=index,name,memory.used,memory.total --format=csv || status=1
  nvidia-smi --query-compute-apps=pid,process_name,used_gpu_memory --format=csv || status=1
fi
exit "$status"

