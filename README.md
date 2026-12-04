# PrefixMesh

KV-cache prefix-aware LLM inference gateway and crash-recoverable multi-turn agent worker in Go (with Python benchmark and chaos suites).

The system is split into two planes:

- **Data plane (`cmd/gateway`)**: Canonicalizes request JSON/tool schemas so map key ordering does not bust vLLM Automatic Prefix Caching (APC), routes across replicas via a 256-shard block-aligned prefix LRU combined with live vLLM `/metrics` telemetry and overflow spillover, proxies SSE streams with `sync.Pool` buffers, enforces Redis Lua RPM/TPM limits with bidirectional settlement and local fallback, coalesces deterministic requests with tenant-isolated `singleflight.DoChan`, and handles pre-TTFT failover via a TTFT/error circuit breaker.
- **Execution plane (`cmd/agent-worker`, `cmd/tool-server`)**: Runs multi-turn tool-using agent workflows on top of PostgreSQL (`pgx/v5`) step checkpoints, Redis Streams consumer groups, lease-based crash recovery, DLQ routing, and idempotent tool execution (`Idempotency-Key`).

## Build & Test

Requires Go 1.25+ for local tests and builds; full benchmark and chaos suites expect Linux with Redis 6, PostgreSQL 14, and 2× GPU running vLLM for the GPU phases.

```bash
go test -race ./...
go vet ./...
bash scripts/build.sh
```

Run the benchmark and chaos harness:

```bash
# CPU suite: race/leak tests, Exp 1 SSE pprof, Exp 3 Redis Lua & singleflight, CPU chaos & worker rehearsal
python3 scripts/run_prefixmesh_suite.py --phase cpu

# Dual-GPU suite (requires 2x GPU + vLLM): Exp 2A/2B routing + Exp 4 live chaos & worker recovery
python3 scripts/run_prefixmesh_suite.py --phase gpu
python3 scripts/run_prefixmesh_suite.py --phase gpu-routing
```

## Benchmarks

Measured on 16-core Linux (`Go 1.25.5`, `Redis 6.0.16`, `PostgreSQL 14.24`) and `2 × NVIDIA A100-PCIE-40GB` running `vLLM 0.24.0` (`Qwen2.5-7B-Instruct`, APC enabled, block size 16). Full tables, bootstrap intervals, and pprof profiles are in [`results/REPORT.md`](results/REPORT.md). (Large per-request dumps `exp2A_routing.json` and `exp2B_routing.json` are omitted from git.)

### Exp 1: SSE Proxy & Scheduler (16-Core Go)

Comparing the baseline proxy (`v0_naive`: single global mutex, per-request 32 KB buffer, full per-frame JSON unmarshal) against `v1_optimized` (256-shard `RWMutex`, `sync.Pool` buffers, zero-alloc byte scanning):

| Metric | `v0_naive` | `v1_optimized` | Delta |
| :--- | ---: | ---: | ---: |
| SSE microbenchmark | 46,781 ns/op | 3,384 ns/op | 13.8× faster |
| Memory per op | 65,896 B/op | 392 B/op | -99.41% |
| Allocs per op | 503 allocs/op | 10 allocs/op | -98.01% |
| 64-conc keep-alive throughput | 11,369 req/s | 13,463 req/s | +18.4% (direct: 14,149) |
| Client TTFT P99 (64-conc) | 10.10 ms | 6.40 ms | -36.6% |
| Gateway ingress P99 (64-conc) | 6.01 ms | 4.36 ms | -27.5% |
| Runtime mutex wait (pprof) | 59.31 ms | 29.87 ms | -49.6% |
| 1,000-stream disconnect test | — | 1,000/1,000 canceled | 0 leaked goroutines (`2 -> 2`) |

Overflow selection uses exact min-load at `N=2` (`4.82 ns/op`) and `O(1)` Power-of-Two-Choices at `N=16 / 64 / 256` (`27.08 / 27.28 / 27.64 ns/op`).

### Exp 2A: Multi-Turn Pipelined Routing (320 Sessions × 4 Turns, 2× A100-40GB)

| Conc. | Strategy / Hash | APC Hit Rate | TTFT P99 (ms) | ITL P95 (ms) | Goodput (req/s) | Ingress P99 (ms) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 16 | `round_robin / approx_bytes` | 64.27% | 884.74 | 74.93 | 9.26 | 1.49 |
| 16 | `least_inflight / approx_bytes` | 65.50% | 1,074.87 | 17.55 | 9.45 | 1.69 |
| 16 | `consistent_hash / approx_bytes` | 76.72% | 679.24 | 56.34 | 10.39 | 1.48 |
| 16 | `prefix_mesh / approx_bytes` | 77.01% | 746.14 | 17.59 | 10.79 | 1.67 |
| 16 | `prefix_mesh / exact_tokens` | 77.08% | 641.66 | 18.06 | 10.71 | 78.97 |
| 32 | `round_robin / approx_bytes` | 63.63% | 1,511.15 | 165.63 | 11.96 | 1.57 |
| 32 | `least_inflight / approx_bytes` | 65.64% | 1,770.22 | 165.11 | 12.77 | 1.73 |
| 32 | `consistent_hash / approx_bytes` | 76.72% | 1,452.05 | 107.31 | 14.68 | 1.61 |
| 32 | `prefix_mesh / approx_bytes` | 75.86% | 1,463.89 | 60.49 | 14.97 | 1.60 |
| 32 | `prefix_mesh / exact_tokens` | 75.64% | 1,511.03 | 90.04 | 14.96 | 83.79 |

Block-aligned `approx_bytes` hashing stays within `0.06–0.22 pp` APC hit rate of `exact_tokens` while keeping gateway ingress P99 at `1.60–1.67 ms` vs `78.97–83.79 ms` (no per-request tokenizer hop). Compared to `round_robin`, `prefix_mesh / approx_bytes` improves goodput by `+16.5%` (c=16) and `+25.2%` (c=32) and cuts ITL P95 substantially (`74.93 -> 17.59 ms` at c=16; `165.63 -> 60.49 ms` at c=32).

### Exp 2B: 80% Single Hot-Prefix Burst (`doc0` = 384 / 480 Requests)

| Conc. | Strategy | GPU 0 / GPU 1 Req Split | GPU 0 / GPU 1 Token Split | APC Hit Rate | TTFT P99 (ms) | Goodput (req/s) |
| ---: | :--- | :---: | :---: | ---: | ---: | ---: |
| 32 | `consistent_hash` | 15.4% / 84.6% | 20.9% / 79.1% | 93.58% | 578.25 | 23.23 |
| 32 | `prefix_mesh` | 49.6% / 50.4% | 51.0% / 49.0% | 92.80% | 770.57 | 26.08 (+12.3%) |
| 48 | `consistent_hash` | 15.4% / 84.6% | 20.9% / 79.1% | 93.58% | 703.14 | 27.39 |
| 48 | `prefix_mesh` | 49.4% / 50.6% | 50.1% / 49.9% | 90.03% | 982.80 | 30.53 (+11.5%) |

Overflow routing spreads the hot prefix evenly across both GPUs and increases goodput by `+12.3%` / `+11.5%`, trading higher TTFT P99 while the second replica warms up on spilled prefixes.

### Exp 3 & 4: Rate Limiting, Cache Coalescing & Chaos Recovery

- **Redis Lua RPM/TPM limiter**: `0` overshoot under 200-concurrency bursts; exact bidirectional refund, top-up, and client-abort settlement; local token-bucket fallback during Redis pause (`0` overshoot).
- **Tenant cache & `singleflight.DoChan`**: 200 concurrent cold-key requests coalesced into `1` upstream call; 20 short-deadline callers returned `504` (`<= 142 ms`) without canceling peer waiters; cross-tenant isolation verified.
- **Dual-A100 failover**: `kill -9` on GPU 1 replica ejected in `0.86 s`; 4 s slow-node gray failure ejected in `9.71 s`. Both triggered 3 pre-TTFT transparent failovers, `0.00%` post-ejection errors, and Half-Open auto-recovery.
- **Durable agent worker**: `kill -9` mid-flight recovered in `13.65 s`, completing `20/20` 4-turn runs with `60` audited tool effects and `0` duplicates (`409` idempotency conflict and `404` cross-tenant checks passed).

## Package Layout

- `cmd/`: `gateway`, `agent-worker`, `tool-server`, and `mock-upstream` entry points.
- `internal/router`, `internal/telemetry`: JSON/tool canonicalizer, 256-shard prefix LRU, vLLM `/metrics` scraper, P2C overflow.
- `internal/proxy`, `internal/resilience`, `internal/metrics`: `v0_naive` and `v1_optimized` SSE proxies, circuit breaker, `Server-Timing`.
- `internal/ratelimit`, `internal/cache`, `scripts/lua/`: Redis Lua pre-deduct/settle scripts, local fallback, tenant-isolated `singleflight.DoChan` cache.
- `internal/agent`, `scripts/init_db.sql`: PostgreSQL (`pgx/v5`) state store, Redis Streams consumer group, lease reaper, and worker loop.
- `bench/`, `configs/`, `results/`: workload generators, benchmark/chaos scripts, YAML/env configs, pprof dumps, and [`results/REPORT.md`](results/REPORT.md).

## License

MIT License. See [LICENSE](LICENSE).
