# PrefixMesh

**KV-Cache Prefix-Aware Distributed LLM Inference Gateway & Durable Multi-Turn Agent Runtime**

[![Go](https://img.shields.io/badge/Go-1.25+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![vLLM](https://img.shields.io/badge/vLLM-0.24.0-blue)](https://github.com/vllm-project/vllm)
[![Redis](https://img.shields.io/badge/Redis-Lua%20%26%20Streams-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-pgx%2Fv5-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

PrefixMesh is a two-plane AI inference infrastructure system written in Go (with Python benchmarking/chaos suites), designed for high-concurrency LLM serving and reliable multi-turn tool-using agents:

- **Data Plane (`cmd/gateway`)**: KV-cache prefix-aware load-balanced routing (canonicalization + 256-shard block-aligned prefix LRU + live vLLM telemetry scoring + `O(1)` Power-of-Two-Choices overflow), zero-allocation SSE streaming reverse proxy, atomic Redis Lua RPM/TPM rate limiting with bidirectional settlement & local-bucket fallback, tenant-isolated `singleflight.DoChan` caching, and TTFT/error-aware circuit breaking with pre-TTFT transparent failover.
- **Execution Plane (`cmd/agent-worker`, `cmd/tool-server`)**: Crash-recoverable multi-turn agent runtime backed by PostgreSQL (`pgx/v5`) transactional step checkpoints, Redis Streams consumer groups, idempotent tool execution (`Idempotency-Key`), tenant isolation, and DLQ handling.

> Full architecture specification: [`DESIGN_PLAN.md`](DESIGN_PLAN.md) · Full audited benchmark & chaos report: [`results/REPORT.md`](results/REPORT.md)

---

## System Architecture

```mermaid
flowchart LR
    Client["Client / Agent SDK"] --> GW["Go Gateway (cmd/gateway)"]

    subgraph DataPlane["Data Plane (Go)"]
        GW --> RL["Redis Lua RPM/TPM Limiter\n(Pre-deduct + Bidirectional Settle)"]
        RL --> Cache["Tenant Cache +\nsingleflight.DoChan"]
        Cache --> Router["Canonicalizer + 256-Shard Prefix LRU\n+ vLLM Telemetry Scorer + P2C Overflow"]
        Router --> Proxy["Zero-Alloc SSE Proxy\n(sync.Pool + Conn Pool + Circuit Breaker)"]
    end

    Proxy --> V0["vLLM Replica 0 (A100-40GB)\nAPC + Prometheus /metrics"]
    Proxy --> V1["vLLM Replica 1 (A100-40GB)\nAPC + Prometheus /metrics"]

    subgraph ExecPlane["Durable Agent Execution Plane"]
        GW --> PG[("PostgreSQL 14 (pgx/v5)\nRun / Step / Ledger / Audit")]
        GW --> RS[("Redis Streams\nConsumer Group + PEL/DLQ")]
        RS --> Worker["Agent Worker (cmd/agent-worker)"]
        Worker --> PG
        Worker --> GW
        Worker --> Tool["Idempotent Tool Server\n(cmd/tool-server)"]
    end
```

---

## Verified Benchmark Highlights

All results below are reproduced end-to-end on real Redis 6, PostgreSQL 14, and dual `NVIDIA A100-PCIE-40GB` GPUs running `vLLM 0.24.0` (`Qwen2.5-7B-Instruct`). Detailed raw tables, 10,000-resample paired bootstrap 95% CIs, and pprof profiles are documented in [`results/REPORT.md`](results/REPORT.md).

### 1. SSE Proxy Optimization & Scheduler Microbenchmarks (`Exp 1`, 16-core Go)

| Metric | `v0_naive` | `v1_optimized` | Delta |
| :--- | ---: | ---: | ---: |
| SSE Microbenchmark Latency | `46,781 ns/op` | **`3,384 ns/op`** | **13.8× faster** |
| Memory Allocated per Op | `65,896 B/op` | **`392 B/op`** | **-99.41%** |
| Allocations per Op | `503 allocs/op` | **`10 allocs/op`** | **-98.01%** |
| 64-Conc Keep-Alive Throughput | `11,369 req/s` | **`13,463 req/s`** | **+18.4%** (95.2% of direct) |
| Client TTFT P99 (64-conc) | `10.10 ms` | **`6.40 ms`** | **-36.6%** |
| Runtime Mutex Wait (pprof) | `59.31 ms` | **`29.87 ms`** | **-49.6%** |
| GC STW P99 Upper Bound | `0.39 ms` | **`0.39 ms`** | Sub-millisecond |
| 1,000-Stream Disconnect Leak Test | — | **`1,000/1,000` canceled** | **0 goroutine leak (`2 → 2`)** |

- **Overflow Scheduling Scalability**: Exact Min-Load at `N=2` (`4.82 ns/op`); `O(1)` Power-of-Two-Choices at `N=16 / 64 / 256` (`27.08 / 27.28 / 27.64 ns/op`).

### 2. Dual-A100 Live vLLM Prefix-Aware Routing (`Exp 2A` & `Exp 2B`)

**Exp 2A — Multi-Turn Pipelined Workload (320 sessions × 4 turns, `Qwen2.5-7B-Instruct`, `2× A100-40GB`)**

| Concurrency | Strategy / Hash | APC Hit Rate | TTFT P99 (ms) | ITL P95 (ms) | Goodput (req/s) | Ingress P99 (ms) |
| :---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 16 | `round_robin / approx_bytes` | 64.27% | 884.74 | 74.93 | 9.26 | 1.49 |
| 16 | `least_inflight / approx_bytes` | 65.50% | 1,074.87 | 17.55 | 9.45 | 1.69 |
| 16 | **`prefix_mesh / approx_bytes`** | **77.01%** | **746.14** | **17.59** | **10.79 (+16.5%)** | **1.67** |
| 16 | `prefix_mesh / exact_tokens` | 77.08% | 641.66 | 18.06 | 10.71 | 78.97 |
| 32 | `round_robin / approx_bytes` | 63.63% | 1,511.15 | 165.63 | 11.96 | 1.57 |
| 32 | `least_inflight / approx_bytes` | 65.64% | 1,770.22 | 165.11 | 12.77 | 1.73 |
| 32 | **`prefix_mesh / approx_bytes`** | **75.86%** | **1,463.89** | **60.49** | **14.97 (+25.2%)** | **1.60** |

> `approx_bytes` block-aligned prefix hashing stays within `0.06–0.22 pp` APC hit rate of `exact_tokens` while cutting gateway ingress P99 by **~50×** (`1.60–1.67 ms` vs. `78.97–83.79 ms`).

**Exp 2B — 80% Single Hot-Prefix Burst (`doc0` receives 384/480 requests)**

| Concurrency | Strategy | GPU 0 / GPU 1 Req Split | GPU 0 / GPU 1 Token Split | Goodput (req/s) | vs. `consistent_hash` |
| :---: | :--- | :---: | :---: | ---: | ---: |
| 32 | `consistent_hash` | `15.4% / 84.6%` | `20.9% / 79.1%` | 23.23 | baseline |
| 32 | **`prefix_mesh`** | **`49.6% / 50.4%`** | **`51.0% / 49.0%`** | **26.08** | **+12.3%** |
| 48 | `consistent_hash` | `15.4% / 84.6%` | `20.9% / 79.1%` | 27.39 | baseline |
| 48 | **`prefix_mesh`** | **`49.4% / 50.6%`** | **`50.1% / 49.9%`** | **30.53** | **+11.5%** |

### 3. Rate Limiting, Cache Coalescing & Chaos Recovery (`Exp 3` & `Exp 4`)

- **Redis Lua RPM/TPM Limiter (`Exp 3`)**: `0` overshoot under 200-concurrency bursts; exact bidirectional refund / top-up / client-abort settlement; automatic local-bucket fallback during Redis pause (`0` overshoot).
- **Tenant Cache + `singleflight.DoChan` (`Exp 3`)**: 200 concurrent cold-key requests coalesced into **1** upstream call; 20 short-deadline callers cleanly returned `504` (`≤ 142 ms`) without canceling peer waiters; strict cross-tenant isolation.
- **Dual-A100 Live Failover (`Exp 4`)**:
  - `kill -9` on GPU 1 replica: ejected in **`0.86 s`**, 3 pre-TTFT transparent failovers, **`0.00%`** post-ejection errors, Half-Open auto-recovery `PASS`.
  - 4 s slow-node gray failure: ejected in **`9.71 s`**, 3 transparent failovers, **`0.00%`** post-ejection errors, Half-Open auto-recovery `PASS`.
- **Durable Agent Worker Crash Recovery (`Exp 4`)**: `kill -9` mid-flight recovered in **`13.65 s`**, **`20/20`** 4-turn runs succeeded, **`60`** audited tool effects with **`0` duplicates**, `409` idempotency conflict & `404` cross-tenant checks `PASS`.

---

## Repository Structure

```text
PrefixMesh/
├── cmd/
│   ├── gateway/          # Prefix-aware LLM gateway & admin API
│   ├── agent-worker/     # Durable Redis Streams + PostgreSQL multi-turn worker
│   ├── tool-server/      # Idempotent external tool execution service
│   └── mock-upstream/    # High-throughput SSE stub for CPU profiling
├── internal/
│   ├── router/           # Canonicalizer, 256-shard prefix LRU, telemetry scorer, P2C overflow
│   ├── proxy/            # v0_naive & v1_optimized zero-alloc SSE proxy + leak tests
│   ├── ratelimit/        # Redis Lua pre-deduct/settle + local token-bucket fallback
│   ├── cache/            # Tenant-isolated cache + singleflight.DoChan per-caller timeout
│   ├── resilience/       # TTFT/error-aware circuit breaker (Closed / Open / Half-Open)
│   ├── telemetry/        # Live vLLM Prometheus /metrics scraper
│   ├── agent/            # PostgreSQL pgx/v5 state store, Redis Streams queue, worker loop
│   ├── config/           # YAML & environment configuration
│   └── metrics/          # Gateway metrics & Server-Timing instrumentation
├── scripts/
│   ├── lua/              # reserve.lua & settle.lua (embedded via go:embed)
│   ├── init_db.sql       # PostgreSQL schema for runs, steps, token ledger, tool audits
│   └── run_prefixmesh_suite.py  # End-to-end CPU & dual-GPU benchmark/chaos orchestrator
├── bench/                # Workload builder, SSE load generator, routing/chaos/report scripts
├── configs/              # gateway.yaml & dual_a100_vllm.env
├── results/              # REPORT.md, pprof profiles, race/vet logs, chaos & exp3 summaries
├── DESIGN_PLAN.md        # Full system design & experimental protocol
└── LICENSE
```

---

## Quick Start

### 1. Run Go Unit Tests & Race Detector

```bash
go test -race ./...
go vet ./...
```

### 2. Build Binaries

```bash
bash scripts/build.sh
```

### 3. Reproduce Benchmark & Chaos Suites (Linux with Redis 6 + PostgreSQL 14)

```bash
# CPU suite: Go race/leak tests, Exp 1 SSE pprof, Exp 3 Redis Lua & singleflight, CPU chaos & worker rehearsal
python3 scripts/run_prefixmesh_suite.py --phase cpu

# Dual-GPU suite (requires 2x GPU + vLLM): Exp 2A/2B routing + Exp 4 live chaos & durable worker recovery
python3 scripts/run_prefixmesh_suite.py --phase gpu
python3 scripts/run_prefixmesh_suite.py --phase gpu-routing
```

> Note: Raw per-request trace dumps (`results/exp2A_routing.json`, `results/exp2B_routing.json`) are excluded from git due to file size; all aggregated metrics, bootstrap confidence intervals, chaos audit records, and pprof profiles are included under [`results/`](results/).

---

## License

MIT License — see [LICENSE](LICENSE).
