#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
for name in gateway agent-worker tool-server mock-upstream; do
  go build -o "bin/$name" "./cmd/$name"
done

