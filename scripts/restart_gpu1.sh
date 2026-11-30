#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/vllm_process.sh
port="${PREFIXMESH_GPU1_PORT:-18102}"
start_vllm 1 "$port"
preflight_vllm "$port" 1

