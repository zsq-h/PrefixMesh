#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/vllm_process.sh
start_vllm 0 18101
start_vllm 1 18102
preflight_vllm 18101 0
preflight_vllm 18102 1

