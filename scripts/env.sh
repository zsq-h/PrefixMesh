#!/usr/bin/env bash
export PREFIXMESH_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PREFIXMESH_ROOT"
if [[ -x .runtime/toolchain/go/bin/go ]]; then
  export PATH="$PREFIXMESH_ROOT/.runtime/toolchain/go/bin:$PATH"
fi
export GOTOOLCHAIN="${GOTOOLCHAIN:-local}"
if [[ -z "${GOMAXPROCS:-}" && -r /sys/fs/cgroup/cpu.max ]]; then
  read -r pm_cpu_quota pm_cpu_period < /sys/fs/cgroup/cpu.max
  if [[ "$pm_cpu_quota" != max ]] && (( pm_cpu_quota <= pm_cpu_period )); then
    export GOMAXPROCS=1
  fi
fi
mkdir -p .runtime results bin

