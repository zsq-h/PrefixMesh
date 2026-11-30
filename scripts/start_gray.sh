#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/process.sh
managed_start gray-1 python3 "$PREFIXMESH_ROOT/scripts/gray_proxy.py"
for _ in $(seq 1 50); do
  if curl -fsS --max-time 1 http://127.0.0.1:18102/health >/dev/null 2>&1; then exit 0; fi
  sleep .1
done
tail -25 .runtime/gray-1.log
exit 1

