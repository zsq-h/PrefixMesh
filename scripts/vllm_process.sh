#!/usr/bin/env bash
source scripts/process.sh
source configs/dual_a100_vllm.env
gpu_env="${PREFIXMESH_GPU_ENV:-$PREFIXMESH_ROOT/.runtime/gpu-venv}"
model_dir="${PREFIXMESH_MODEL_DIR:-$PREFIXMESH_ROOT/.runtime/model}"

start_vllm() {
  local gpu="$1" port="$2" name="gpu-$1"
  test -x "$gpu_env/bin/vllm"
  test -s "$model_dir/tokenizer.json"
  managed_start "$name" setsid env CUDA_VISIBLE_DEVICES="$gpu" VLLM_SERVER_DEV_MODE="$VLLM_SERVER_DEV_MODE" HF_HUB_OFFLINE=1 \
    "$gpu_env/bin/vllm" serve "$model_dir" --served-model-name "$SERVED_MODEL" \
    --host 127.0.0.1 --port "$port" --tensor-parallel-size 1 \
    --enable-prefix-caching --block-size "$VLLM_BLOCK_SIZE" --max-model-len "$VLLM_MAX_MODEL_LEN" \
    --gpu-memory-utilization "$VLLM_GPU_MEMORY_UTILIZATION" --enable-auto-tool-choice --tool-call-parser hermes
}
preflight_vllm() {
  local base="http://127.0.0.1:$1" name="gpu-$2" output
  for _ in $(seq 1 300); do
    if curl -fsS --max-time 1 "$base/health" >/dev/null; then break; fi
    if ! managed_alive "$name"; then tail -50 ".runtime/$name.log" >&2; return 1; fi
    sleep 1
  done
  output="$(curl -fsS --max-time 10 "$base/metrics")"
  for key in num_requests_running num_requests_waiting kv_cache_usage_perc prefix_cache_hits_total prefix_cache_queries_total; do
    if ! grep -Eq "^vllm:$key([ {])" <<< "$output"; then
      printf 'Missing live vLLM metric %s at %s\n' "$key" "$base" >&2
      return 1
    fi
  done
  test "$(curl -fsS -X POST -o /dev/null -w '%{http_code}' "$base/reset_prefix_cache")" = 200
  curl -fsS -H 'Content-Type: application/json' --data '{"model":"Qwen2.5-7B-Instruct","messages":[{"role":"user","content":"Tokenization preflight"}]}' "$base/tokenize" |
    python3 -c 'import json,sys; assert json.load(sys.stdin)["tokens"]'
}

