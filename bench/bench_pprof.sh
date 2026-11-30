#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/../scripts/env.sh"
go test -run '^$' -bench '^BenchmarkRouting$' -benchmem -count=3 -benchtime=250ms ./internal/router | tee results/exp1_routing.txt
go test -run '^$' -bench '^BenchmarkSSE$' -benchmem -count=3 -benchtime=250ms ./internal/proxy | tee results/exp1_sse_bench.txt
for path in v0_naive v1_optimized; do
  glob="^BenchmarkSSE$/^$path$"
  go test -o ".runtime/exp1-proxy.test" -run '^$' -bench "$glob" -benchmem -benchtime=2s \
    -cpuprofile "results/$path.cpu.pb.gz" -memprofile "results/$path.heap.pb.gz" \
    -mutexprofile "results/$path.mutex.pb.gz" -mutexprofilefraction=1 ./internal/proxy | tee "results/$path.profile_bench.txt"
  go tool pprof -top -nodecount=15 "results/$path.cpu.pb.gz" > "results/$path.cpu.top15.txt"
  go tool pprof -top -alloc_space -nodecount=15 "results/$path.heap.pb.gz" > "results/$path.heap.top15.txt"
  go tool pprof -top -nodecount=15 "results/$path.mutex.pb.gz" > "results/$path.mutex.top15.txt"
done
go build -o .runtime/sse-load ./bench/sse_load.go
python3 bench/bench_sse.py
for path in v0_naive v1_optimized; do
  for kind in cpu heap mutex; do
    opts=()
    if [[ "$kind" == heap ]]; then opts=(-alloc_space); fi
    go tool pprof -top -nodecount=15 "${opts[@]}" "results/$path.http.$kind.pb.gz" > "results/$path.http.$kind.top15.txt"
  done
done

