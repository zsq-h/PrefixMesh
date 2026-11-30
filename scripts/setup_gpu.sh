#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source configs/dual_a100_vllm.env
mkdir -p results
gpu_list="$(nvidia-smi --query-gpu=index,name,memory.total --format=csv,noheader,nounits)"
printf '%s\n' "$gpu_list"
awk -F, '$1 ~ /^[01]$/ && $2 ~ /A100/ && $3+0 >= 39000 && $3+0 <= 43000 {n++} END {exit n != 2}' <<< "$gpu_list" || {
  echo 'GPU stage requires visible 40 GiB A100 replicas at indexes 0 and 1.' >&2
  exit 1
}
nvidia-smi --query-gpu=index,memory.used --format=csv,noheader,nounits > results/gpu_memory_baseline.csv
export HF_HUB_OFFLINE=1
if [[ -n "${PREFIXMESH_GPU_ENV:-}" ]]; then
  gpu_env="$PREFIXMESH_GPU_ENV"
else
  gpu_env="$PREFIXMESH_ROOT/.runtime/gpu-venv"
fi
if [[ ! -x "$gpu_env/bin/vllm" || ! -x "$gpu_env/bin/modelscope" ]]; then
  python3 -m venv "$gpu_env"
  PIP_INDEX_URL="${PIP_INDEX_URL:-https://pypi.org/simple}" \
    "$gpu_env/bin/python" -m pip install "vllm==$VLLM_VERSION" modelscope
fi
model_dir="${PREFIXMESH_MODEL_DIR:-$PREFIXMESH_ROOT/.runtime/model}"
mkdir -p "$model_dir"
if [[ ! -f "$model_dir/.prefixmesh_model_ready" ]]; then
  "$gpu_env/bin/modelscope" download --model "$MODEL_ID" --local_dir "$model_dir"
  test -s "$model_dir/tokenizer.json"
  test -s "$model_dir/config.json"
  touch "$model_dir/.prefixmesh_model_ready"
fi
"$gpu_env/bin/python" -c 'import vllm; print(vllm.__version__)' > results/vllm_version.txt
nvidia-smi --query-gpu=index,name,memory.total,driver_version --format=csv > results/gpu_hardware.txt
sha256sum "$model_dir/config.json" "$model_dir/tokenizer.json" > results/gpu_model_config_sha256.txt

