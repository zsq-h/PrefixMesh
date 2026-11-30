#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/process.sh
routing_only="${PREFIXMESH_ROUTING_ONLY:-0}"
if [[ "$routing_only" != 1 ]]; then
  managed_start tool-server "$PREFIXMESH_ROOT/bin/tool-server"
fi
managed_start gateway env "PREFIXMESH_HASH=${PREFIXMESH_HASH:-approx_bytes}" "$PREFIXMESH_ROOT/bin/gateway"
for _ in $(seq 1 100); do
  if curl -fsS --max-time 1 http://127.0.0.1:18080/health >/dev/null 2>&1; then
    if [[ "$routing_only" == 1 ]]; then exit 0; fi
    if curl -fsS --max-time 1 http://127.0.0.1:18200/health >/dev/null 2>&1; then
      managed_start agent-worker "$PREFIXMESH_ROOT/bin/agent-worker"
      exit 0
    fi
  fi
  sleep .1
done
tail -25 .runtime/gateway.log
exit 1

