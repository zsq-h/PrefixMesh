下面是经过 8 项架构与面试风控审查后的 **`PrefixMesh` 工程设计与评测方案终版（v2.0 Final）**。该文档完全独立、零学术数据集依赖，可直接保存为项目根目录的 `DESIGN_PLAN.md` 交由 Codex 端到端执行。

---

# PrefixMesh（终版 v2.0）：基于 Go + vLLM 的 KV-Cache 前缀感知分布式推理路由网关与可靠多轮 Agent 执行引擎

> **定位**：面向 2026 大厂 **Go 高并发后端开发 / AI 平台与 Agent 工程研发 / AI Infra 推理服务研发** 的生产级双平面系统。  
> **硬件配置**：开发与 CPU 压测阶段（Phase 1–4）可使用**无卡模式（0 GPU 费用）**；真实多副本推理与混沌测试阶段（Phase 5）使用 **`2× NVIDIA A100-PCIE-40GB`**（配套 `≥ 16 CPU / ≥ 64 GB RAM / ≥ 50 GB` 磁盘）。

---

## 1. 解决的生产痛点与架构定位

多副本大模型推理集群（`vLLM` / `SGLang`）承载线上 **多租户多轮对话、Tool-Use Agent 与共享长文档 RAG** 流量时，存在 4 个核心工业难题：
1. **KV-Cache 孤岛效应**：`Round-Robin` / `Least-Requests` 把同一会话的递增长前缀打散到不同 GPU 副本，破坏 vLLM 的 Automatic Prefix Caching（APC），导致大量重复 Prefill、TTFT 飙升。
2. **纯一致性哈希的热点尾延迟爆炸**：Zipf 倾斜的热门长前缀高并发流量压向同一 GPU 副本，导致单卡队列积压、P99 TTFT 雪崩，而其他副本闲置。
3. **LLM 特有流量治理与高并发代理瓶颈**：传统 QPS 限流管不住 4k–8k Token 长请求；高并发 SSE 流式转发容易引发 Go 堆分配激增与 GC STW 抖动；慢节点灰故障会拖垮全局尾延迟。
4. **多轮 Agent 异步执行的分布式可靠性**：Worker 中途崩溃或客户端超时重试极易引发重复扣费、重复调用副作用工具或长轨迹丢失。

**`PrefixMesh`** 采用 **双平面解耦架构**（两个独立 Go 二进制）：
- **数据面（`cmd/gateway`）**：KV-Cache 前缀感知路由调度器 + 零拷贝 SSE 流式代理 + Redis Lua 双轨限流 + 租户隔离 SingleFlight 缓存 + 滑动窗口熔断与首字前透明故障转移。
- **执行面（`cmd/agent-worker` + `cmd/tool-server`）**：基于 PostgreSQL（`pgxpool`）与 Redis Streams 的可靠多轮 Agent 异步执行引擎，经由 `gateway` 发起黏性前缀推理，支持多实例幂等、分布式租约与 `kill -9` 崩溃断点续跑。

---

## 2. 系统总体架构

```text
          ┌──────────────────────────────────────────────────────────────┐
          │   Clients / Production Traffic Generator & Chaos Test Suite  │
          │  (OpenAI /v1/chat/completions SSE  &  /v1/agent/runs Async)  │
          └──────────────────────────────┬───────────────────────────────┘
                                         │ HTTP/1.1 Keep-Alive + X-Request-ID
                                         ▼
┌────────────────────────────────────────────────────────────────────────────────────┐
│                    Data Plane: PrefixMesh Go Gateway (cmd/gateway)                 │
│                                                                                    │
│  ┌────────────────────────────┐  ┌──────────────────────────────┐  ┌────────────┐  │
│  │ 1. Redis Lua Dual-Track    │  │ 2. Tenant-Isolated Redis +   │  │ 3. Metrics │  │
│  │    Limiter (RPM + TPM)     │─▶│    SingleFlight(DoChan) Cache│  │ /metrics & │  │
│  │ (TIME-based, Pre-Reserve & │  │ (Key含tenant+tools, 独立超时) │  │ /pprof     │  │
│  │  Bidirectional Settle)     │  └──────────────┬───────────────┘  └────────────┘  │
│  └────────────────────────────┘                 ▼                                  │
│  ┌──────────────────────────────────────────────────────────────────────────────┐  │
│  │ 4. Canonicalizer + 256-Shard Block-Aligned Prefix-Aware Scheduler            │  │
│  │   • Deterministic JSON/Tool-Schema Canonicalizer (保护 vLLM APC 不因键序失效) │  │
│  │   • Pluggable Block Hash: approx_bytes (64B) vs exact_tokens (16-token BPE)  │  │
│  │   • 256-Shard sync.RWMutex Bounded LRU + TTL Decay                           │  │
│  │   • Dual Telemetry: Atomic Inflight + 250ms vLLM /metrics Scraper            │  │
│  │   • Adaptive Overflow: Exact Min-Load (N<=4) / O(1) P2C Sampling (N>4)       │  │
│  └────────────────────────────────────────┬─────────────────────────────────────┘  │
│                                           ▼                                        │
│  ┌──────────────────────────────────────────────────────────────────────────────┐  │
│  │ 5. Zero-Copy SSE Proxy (sync.Pool) + Sliding-Window Circuit Breaker          │  │
│  │   • Pre-First-Byte Failover (5xx / ConnErr / TTFT-Timeout Gray Failure)      │  │
│  │   • Client Disconnect -> Instant Upstream Context Cancel (0 Goroutine Leak)  │  │
│  └────────────────────────┬────────────────────────────────┬────────────────────┘  │
└───────────────────────────┼────────────────────────────────┼───────────────────────┘
                            │                                │
             ┌──────────────▼──────────────┐  ┌──────────────▼──────────────┐
             │ vLLM Replica-0 (A100 GPU 0) │  │ vLLM Replica-1 (A100 GPU 1) │
             │  :18101  APC=ON block=16    │  │  :18102  APC=ON block=16    │
             │  VLLM_SERVER_DEV_MODE=1     │  │  VLLM_SERVER_DEV_MODE=1     │
             └─────────────────────────────┘  └─────────────────────────────┘

┌────────────────────────────────────────────────────────────────────────────────────┐
│                Execution Plane: Reliable Agent Runtime (cmd/agent-worker)          │
│  • PostgreSQL 14/16 (pgx/v5 + pgxpool):                                            │
│    INSERT ... ON CONFLICT (idempotency_key) DO NOTHING + Turn-Level Step Commit    │
│  • Redis Streams Consumer Group + DLQ + Distributed Lease (SET NX PX + Heartbeat)  │
│  • Crash-Recovery Reaper: Reclaims expired lease after `kill -9`, resumes Turn k+1 │
│  • Calls PrefixMesh Gateway (sticky prefix) & Standalone Go Tool Server (:18200)   │
└────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. 五大核心模块详细规范

### 模块 1：确定性前缀规范化 + 256 分片 KV-Cache 前缀感知调度器（`internal/router/`, `internal/telemetry/`）
1. **Deterministic Prompt & Tool Schema Canonicalizer**：
   - 对请求体中 `tools`（JSON Schema 字典按 Key 字典序递归规范化）与前缀 `messages` 做确定性序列化，杜绝 Go `map` 随机遍历顺序击穿 vLLM APC 缓存。
2. **双模式链式块哈希（支持公平消融对比）**：
   - 链式哈希严格模拟 vLLM APC 块依赖语义：$h_0 = \text{FNV64a}(B_0),\ h_i = \text{FNV64a}(h_{i-1} \| B_i)$。
   - **`approx_bytes` 模式**：对规范化 UTF-8 前缀按 `64 bytes` 切块（亚微秒零外部依赖，对标 `llm-d` 近似路由）。
   - **`exact_tokens` 模式**：加载本地 `Qwen2.5-7B-Instruct` 的 `tokenizer.json`（或本地轻量高频缓存 Tokenize 服务）按 `block_size=16 tokens` 精确切块，直接对比两种模式在真实双卡 vLLM 上的实际 KV 命中率与网关路由延迟权衡。
3. **256 分片并发 LRU 索引**：
   - 按 `h & 0xFF` 划分 256 个分片，每分片独立 `sync.RWMutex` + 容量上限 LRU + TTL（默认 300s），计算各健康副本最长连续前缀命中比例 $\text{HitRatio}(req, r) = \text{LCP}(req, r) / m$。
4. **双源实时负载感知 + 自适应过载溢出**：
   - **网关本地原子计数器**：每副本维护 `atomic.Int64` 类型的 `inflight_reqs` 与 `inflight_prompt_tokens`（零延迟感知突刺）。
   - **后台 `/metrics` 轮询（250ms）**：启动时自动探测并校验 vLLM 0.24 实际指标名（`vllm:num_requests_running`、`vllm:num_requests_waiting`、`vllm:kv_cache_usage_perc`、`vllm:prefix_cache_hits_total`、`vllm:prefix_cache_queries_total`），缺失直接 fail-fast。
   - **联合打分与自适应溢出**：
     $$\text{Score}(r) = \alpha \cdot \text{HitRatio}(req, r) - \beta \cdot \frac{\text{Inflight}(r) + \text{Waiting}(r)}{C_{\text{soft}}} - \gamma \cdot \text{KVUsage}(r)$$
     默认 $\alpha=1.0,\ \beta=0.65,\ \gamma=0.80,\ C_{\text{soft}}=16$。当最高分副本超过过载阈值（`Inflight+Waiting >= C_hard` 或 `KVUsage >= 0.88` 或与最轻负载副本队列差 `>= overload_gap`）时触发过载溢出：
     - **$N \le 4$（如双卡 A100）**：直接精确选择最轻负载健康副本（**Exact Min-Load Overflow**，不把 2 节点硬称为 P2C）；
     - **$N > 4$（大规模集群）**：使用 **$O(1)$ Power-of-Two-Choices (P2C)** 随机双采样择优（在 CPU 扩展性压测中验证 $N=2, 16, 64, 256$ 副本）。
5. **4 种可切换对照策略（请求头 `X-Router-Policy`）**：
   - `round_robin` / `least_inflight` / `consistent_hash`（150 虚拟节点、无溢出）/ `prefix_mesh`。

---

### 模块 2：零拷贝 SSE 流式代理 + `v0_naive` vs `v1_optimized` `pprof` 深度调优（`internal/proxy/`）
- **标准库极致网络栈**：Go 1.23+ `net/http` + 调优 `http.Transport`（`MaxIdleConns=1024`, `MaxIdleConnsPerHost=256`, `DisableCompression=true`），透传 `X-Request-ID` 与结构化日志 `log/slog`。
- **客户端断连即时上游取消与零泄漏**：客户端断开时 `req.Context().Done()` 立刻 cancel 上游 HTTP 流，释放 GPU Decode 槽位并精确扣减 `inflight_reqs`；单测强制校验 1,000 次并发流/断连前后 `runtime.NumGoroutine()` 无增长泄漏。
- **真实可复现的 `v0_naive` vs `v1_optimized` 代码路径**：
  - `v0_naive`：单一全局 `sync.Mutex` 前缀索引 + 每请求独立 `make([]byte, 32KB)` 读缓冲 + 对每条 SSE `data:` 行完整 `json.Unmarshal` 到 `map[string]any`。
  - `v1_optimized`：256 分片 `sync.RWMutex` + **`sync.Pool` 复用读写缓冲与扫描器** + 零分配字节扫描透传（仅标记首个有效 delta 的 TTFT，仅对含 `"usage"` 的末尾帧做轻量 struct 解析，强制向上游注入 `stream_options: {"include_usage": true}`）。

---

### 模块 3：Redis + Lua 原子双轨限流 & 租户隔离 SingleFlight 缓存（`internal/ratelimit/`, `internal/cache/`）
1. **Redis Lua 原子双轨限流（RPM + TPM 预扣 & 双向结算）**：
   - **`scripts/lua/reserve.lua`**：完全使用 Redis 服务端 **`redis.call('TIME')`**（杜绝多网关时钟漂移）；原子校验并扣减租户 `RPM` 与 `TPM` 桶。预扣 Token 采用 **中英文分段保守估算**（ASCII `len/4` + 非 ASCII rune `×1.5` + `max_tokens`，未传 `max_tokens` 时按安全默认上限 `1024` 估算），超限返回 `429 Too Many Requests` + `Retry-After`。
   - **`scripts/lua/settle.lua`（双向结算）**：SSE 结束/断连/出错时执行——实际耗用 `< 预扣` 则退还差额（上限 `tpm_burst`）；实际耗用 `> 预扣` 则补扣超额（允许有界负余额 `-0.1 * burst` 下周期补齐，防绕过）。令牌桶连续按速率回充，天然避免网关进程 `kill -9` 导致配额永久锁死。
   - **Redis 故障降级**：Redis 超时（`> 50ms`）自动降级本地内存令牌桶并上报指标，保障核心推理可用。
2. **多租户隔离缓存 + `singleflight.DoChan` 防击穿与独立超时**：
   - 仅对确定性非流式请求（`temperature == 0 && stream == false && X-Cache-Policy: enable`）启用。
   - **硬隔离 Cache Key**：`SHA256(tenant_id || model || canonical_messages || canonical_tools || temperature || top_p || max_tokens || stream)`，杜绝跨租户与跨工具串味。
   - **防击穿 + 防连坐超时**：未命中时用 **`singleflight.Group.DoChan`** 合并高并发冷 Key，并配合 `select { case res := <-ch: ... case <-ctx.Done(): return 504 }` 确保单个慢上游不会把 200 个已超时的客户端协程永久挂死；写回 Redis 时叠加 `±10%` 随机 TTL 抖动防缓存雪崩。

---

### 模块 4：滑动窗口熔断器 & 首字前透明故障转移（`internal/resilience/`）
- **10 秒滑动窗口熔断器（Per-Replica）**：10 个 1s 时间桶统计请求数与失败数（5xx / 连接拒绝 / EOF / 首字超时）。
  - `Closed → Open`：样本 `≥ 5` 且错误率 `≥ 50%`，或连续失败 `≥ 3` 次立即摘除；
  - `Open → Half-Open`：冷却 `5s` 且后台 `/health` 探针连续 `2` 次 HTTP 200 后放行至多 2 个试探请求；全成功则恢复 `Closed`。
- **Pre-First-Byte 透明切换（抓慢节点灰故障）**：
  - 在向客户端冲刷首个字节之前，若遇到连接失败、5xx 或超出 `X-TTFT-Timeout-Ms`（如 `3000ms`），立刻 cancel 当前上游、记熔断失败并在剩余健康副本透明重试一次（`max_retries=1`），客户端零报错无感知；首字已发出后绝不二次拼接损坏流。

---

### 模块 5：基于 PostgreSQL + Redis Streams 的可靠多轮 Agent 执行引擎（`internal/agent/`, `cmd/agent-worker`, `cmd/tool-server`）
1. **PostgreSQL 14/16（`pgx/v5` + `pgxpool`）分布式状态持久化**：
   - `agent_runs(run_id PK, tenant_id, idempotency_key UNIQUE, status, request_json, final_answer, completed_turns, total_tokens, created_at, updated_at, error_msg)`
   - `agent_steps(run_id, step_idx, step_type, tool_call_id UNIQUE, args_hash, output_json, latency_ms, created_at, PRIMARY KEY(run_id, step_idx))`
   - 接收 `POST /v1/agent/runs`（带 `Idempotency-Key`）时，用 `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING run_id` 保证多网关实例并发重放时的强幂等。
2. **Redis Streams + 分布式租约（Lease）+ DLQ + 断点续跑**：
   - 任务写入 Redis Stream `prefixmesh:agent:runs`（Consumer Group `workers`），不可恢复失败转入死信队列 `prefixmesh:agent:dlq`。
   - Worker 消费前抢占租约 `SET prefixmesh:lease:<run_id> <worker_id> NX PX 8000` 并每 2.5s 心跳续期；每个 LLM Turn（经 `gateway` + `X-Session-ID: <run_id>`）和 Tool Call 均先提交 PostgreSQL 事务，再推进下一步。
   - **崩溃恢复 Reaper**：后台定时扫描 `status='RUNNING'` 且 Lease 已过期的任务，接管租约并从 `agent_steps` 重建历史消息，**精准从 `last_committed_step + 1` 续跑**。
3. **独立业务工具服务（`cmd/tool-server`，纯 Go，零学术依赖）**：
   - 提供 3 个模拟生产业务工具：`doc_lookup`（技术文档检索）、`sql_readonly_query`（只读订单/指标查询）、`policy_check`（规则校验），每次调用强制校验并落盘唯一 `X-Tool-Call-ID` 至审计日志（支持通过管理接口动态注入慢延迟/500 故障），用于在 `kill -9` 混沌测试中精确核验 **0 次重复工具调用**。

---

## 4. 三类工业级压测负载（彻底去学术化）

所有负载由 `bench/build_workloads.py` 以固定随机种子确定性生成（零 HotpotQA/Wiki 依赖）：
1. **Workload A — 多租户多轮 Agentic 对话流（对标 ShareGPT + 线上 Agent 流量）**：
   - 采样业界标准 **ShareGPT 真实对话长度分布**（或严格匹配其分布的多轮技术/编码问答语料），叠加 **12 个独立租户的 1,024–2,048 token System Prompt + 规范化 JSON Tool Schema**；
   - 共 **320 条多轮会话 × 4 轮递增上下文**（单会话末尾达 2,500–4,200 tokens，总工作集约 **90 万+ tokens > 单张 A100-40GB 的 ~36 万 KV Cache 容量**，确保不会因工作集过小导致轮询意外高命中），按 **泊松到达（Poisson Arrival）** 在并发 16 & 32 下压测。
2. **Workload B — Zipf($s=1.2$) 倾斜热点长上下文突发流（对标企业共享文档/代码库 RAG 流量）**：
   - 构造 **20 份 2,048–4,096 token 的共享技术文档/代码仓库上下文前缀**，按 **Zipf($s=1.2$)** 倾斜分布（~80% 请求集中命中 Top-2 热门前缀，20% 落入长尾冷前缀），在并发 32 & 48 下持续突刺，专门检验单卡热点倾斜下 `consistent_hash` 的 P99 恶化与 `prefix_mesh` 负载溢出的削峰效果。
3. **Workload C — 业务工具链多轮执行与混沌流**：
   - 20 条 4 轮工具调用任务（叠加 20 条重复 `Idempotency-Key` 并发重放），调用 `gateway` + `cmd/tool-server`，在中途强杀 Worker 核验幂等性与零重复工具执行。

---

## 5. 五组实测实验与硬性验收门禁

| 实验 | 运行阶段 | 核心对照与方法 | 必出实测指标与 PASS 门禁 |
|---|---|---|---|
| **Exp 1** | Phase 4 (CPU) | **Go 数据面 `v0_naive` vs `v1_optimized` 微基准 + `pprof` 剖析 + $N=2/16/64/256$ 副本扩展性基准** | 输出 `go test -bench` 与高并发 SSE 压测对比（QPS、网关自身 P50/P99 开销 `< 1–2ms`、`B/op`、`allocs/op` 降幅 `≥ 50%`、GC STW P99、Mutex 锁竞争）+ 保存 `.pb.gz` 与 Top-15 文本；$N=256$ 下验证 P2C $O(1)$ 路由微秒级延迟；客户端断连测试 `runtime.NumGoroutine()` **零泄漏** |
| **Exp 2A** | Phase 5 (`2× A100`) | **Workload A 多轮递增前缀路由对照**（`round_robin` / `least_inflight` / `consistent_hash` / `prefix_mesh`，外加 `approx_bytes` vs `exact_tokens` 消融） | 启动双副本 vLLM（GPU 0 `:18101` & GPU 1 `:18102`，`--enable-prefix-caching --block-size 16 --max-model-len 8192 --gpu-memory-utilization 0.85` + **`VLLM_SERVER_DEV_MODE=1`**），每策略前调 `POST /reset_prefix_cache` 验证 `200 OK` 清缓存；实测真实 **vLLM Prefix Hit Rate (%)**、**TTFT P50/P95/P99**、**ITL/TPOT**、**Goodput (req/s, tok/s)** 及 10,000 次配对 Bootstrap 95% CI |
| **Exp 2B** | Phase 5 (`2× A100`) | **Workload B Zipf($s=1.2$) 热点倾斜对照**（4 策略同上，高并发 32 & 48） | 清晰展示 `consistent_hash` 单卡排队倾斜导致 P99 TTFT 显著劣化，而 `prefix_mesh`（Load-Weighted Overflow）同时在 **P99 TTFT 与系统 Goodput** 显著领先 `round_robin` 与 `consistent_hash` |
| **Exp 3** | Phase 4 (CPU + Redis) | **200 并发 Redis Lua 双轨限流原子性 + SingleFlight `DoChan` 防击穿与独立超时压测** | ① 200 并发下配额超发 **`overshoot == 0`**，流中途取消/超额双向结算精确无误；② 200 并发相同冷 Key 合并为 **`1` 次** 上游调用（削峰 `99.5%`），短超时调用方按自身 `ctx` 提前退出不被慢上游拖死；③ 停 Redis 时无缝切本地降级桶无 500 |
| **Exp 4** | Phase 5 (`2× A100` + Live PG/Redis) | **3 项真实混沌故障注入测试** | ① **强杀 GPU 1 vLLM (`kill -9`)**：实测熔断摘除耗时、首字前透明切换成功数、摘除后 `0%` 报错、重启后自动 Half-Open 恢复；② **慢节点灰故障（注入 4s TTFT 延迟）**：验证 TTFT 超时切换保护整体 P99；③ **强杀 Agent Worker (`kill -9`)**：20 任务 + 20 重复幂等键，重启后 **20/20 完成、`tool-server` 审计日志确认 0 次重复工具调用、PostgreSQL 确认 0 条重复任务** |

---

## 6. 项目目录与 Codex 执行清单

```text
PrefixMesh/
├── DESIGN_PLAN.md                 # 本终版设计文档
├── go.mod / go.sum
├── configs/
│   ├── gateway.yaml               # 生产默认配置（256分片、权重、限流、熔断、PG/Redis）
│   └── dual_a100_vllm.env         # 双卡 A100-40GB vLLM 启动参数（含 VLLM_SERVER_DEV_MODE=1）
├── scripts/
│   ├── lua/{reserve.lua,settle.lua}
│   ├── init_db.sql                # PostgreSQL agent_runs & agent_steps 建表与索引
│   ├── start_deps.sh              # 启动本地 PostgreSQL + Redis（端口 16379）
│   ├── start_dual_vllm.sh         # 启动 GPU 0 (:18101) + GPU 1 (:18102) 并预检 /metrics 与 /reset_prefix_cache
│   ├── stop_all.sh                # 一键优雅清理所有进程
│   └── run_prefixmesh_suite.py    # 总控脚本（支持 --phase cpu / gpu / all）
├── cmd/
│   ├── gateway/main.go            # 数据面网关（HTTP/SSE + /metrics + /debug/pprof）
│   ├── agent-worker/main.go       # 执行面可靠多轮 Agent Worker
│   ├── tool-server/main.go        # 独立幂等业务工具服务（带审计日志与故障注入接口）
│   └── mock-upstream/main.go      # 仅用于 Phase 4 纯 Go pprof 微基准的轻量 SSE Stub
├── internal/
│   ├── config/
│   ├── router/                    # canonicalizer.go, prefix_index.go (256-shard), naive_index.go, scheduler.go
│   ├── telemetry/                 # vLLM /metrics 指标自动探测抓取 + 原子负载追踪
│   ├── proxy/                     # sse_proxy.go (v1 sync.Pool零拷贝) + naive_proxy.go (v0对照)
│   ├── ratelimit/                 # Redis Lua 双轨限流 + 本地降级桶
│   ├── cache/                     # 租户隔离 Redis + singleflight.DoChan 缓存
│   ├── resilience/                # 滑动窗口熔断器 + Pre-First-Byte TTFT 透明切换
│   ├── agent/                     # pgxpool 存储 + Redis Streams + Lease + Crash Reaper
│   └── metrics/                   # Prometheus 指标注册
├── bench/
│   ├── build_workloads.py         # 生成 ShareGPT 分布多租户多轮流 & Zipf(1.2) 热点流
│   ├── bench_pprof.sh             # Exp 1: v0_naive vs v1_optimized + pprof + N=2..256 扩展性
│   ├── bench_routing.py           # Exp 2A & 2B: 真实双卡 A100 四策略路由 + Bootstrap CI
│   ├── bench_ratelimit_cache.py   # Exp 3: 200 并发原子限流 + SingleFlight DoChan 压测
│   ├── bench_chaos.py             # Exp 4: 3 项真实混沌故障注入
│   └── generate_report.py         # 汇总所有 JSON 生成 results/REPORT.md
└── results/                       # 所有原始 JSON、pprof 剖析文件与最终 REPORT.md
```

### 硬性代码与交付门禁
1. `go vet ./...` 与 `go test -race -count=1 ./...` 必须 **100% 通过且 0 data race**。
2. 严禁用 Mock 数据替代任何真实 GPU 表格数字；`results/REPORT.md` 必须记录硬件信息、vLLM 版本、真实 `/metrics` 前缀命中率差值、95% Bootstrap CI、pprof 原始指标及混沌测试审计断言结果。
3. 全部完成后运行 `scripts/stop_all.sh` 确认双卡 A100 显存完全释放。

---

### 给 Codex 的直接执行提示词（新机器建好后直接复制即可）

```text
请严格按照项目根目录的 DESIGN_PLAN.md 实现并验证 PrefixMesh：
1. 若当前为无卡模式，先执行 Phase 1–4（安装 Go 1.23+、PostgreSQL、Redis，完成全部 Go 数据面/执行面/业务工具服务开发，确保 go vet ./...、go test -race -count=1 ./... 与 Goroutine 零泄漏测试全部通过，并跑完 Exp 1 pprof/扩展性基准、Exp 3 限流与 SingleFlight DoChan 压测及 Worker 崩溃续跑预演）。
2. 当 2× A100-40GB 就绪后，执行 Phase 5（使用 ModelScope 下载 Qwen/Qwen2.5-7B-Instruct，开启 VLLM_SERVER_DEV_MODE=1 启动 GPU0/GPU1 双副本 vLLM，先预检 /metrics 与 POST /reset_prefix_cache 返回 200，再依次跑完 Exp 2A 多租户多轮流、Exp 2B Zipf 热点流及 Exp 4 三项真实混沌测试），最终由 bench/generate_report.py 自动汇总生成 results/REPORT.md，并运行 scripts/stop_all.sh 释放显存。
严禁编造任何数据或用 Mock 结果替代 GPU 实测。
```

新机器开好后把 SSH 发给我，或者直接把上面这份终版方案存成新机器的 `DESIGN_PLAN.md` 给 Codex 跑都行！等 `SearchRL-verl` 和 `PrefixMesh` 都出最终 `REPORT.md` 后，我帮你一次性整合进最终 1 页简历里。