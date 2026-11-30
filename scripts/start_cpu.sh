#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/process.sh
wait_http() {
  local path="$1"
  for _ in $(seq 1 100); do
    if curl -fsS --max-time 1 "$path" >/dev/null 2>&1; then return 0; fi
    sleep .1
  done
  printf 'Timed out waiting for %s\n' "$path" >&2
  return 1
}
managed_start mock-0 "$PREFIXMESH_ROOT/bin/mock-upstream" -listen 127.0.0.1:18101
managed_start mock-1 "$PREFIXMESH_ROOT/bin/mock-upstream" -listen 127.0.0.1:18102
wait_http http://127.0.0.1:18101/health
wait_http http://127.0.0.1:18102/health
managed_start tool-server "$PREFIXMESH_ROOT/bin/tool-server"
wait_http http://127.0.0.1:18200/health
managed_start gateway env "PREFIXMESH_PATH=${PREFIXMESH_PATH:-v1_optimized}" "PREFIXMESH_RPM=${PREFIXMESH_RPM:-60000}" "PREFIXMESH_TPM=${PREFIXMESH_TPM:-50000000}" "PREFIXMESH_PROFILE_MUTEX=${PREFIXMESH_PROFILE_MUTEX:-0}" "$PREFIXMESH_ROOT/bin/gateway"
wait_http http://127.0.0.1:18080/health
managed_start agent-worker "$PREFIXMESH_ROOT/bin/agent-worker"

