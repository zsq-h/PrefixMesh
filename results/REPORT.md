# PrefixMesh 实测报告

最近 CPU 验收时间为 2026-11-27T14:26:55+08:00（Asia/Shanghai）。实例运行 Ubuntu 22.04.5 LTS，CPU 为 Intel Xeon Processor (Cascadelake)，容器配额 16.0 核、内存 140.0 GiB。数据盘总容量 97.9 GiB。

工具链使用 `go version go1.25.5 linux/amd64`、`PostgreSQL 14.24 (Ubuntu 14.24-0ubuntu0.22.04.1)` 和 `Redis server v=6.0.16 sha=00000000:0 malloc=jemalloc-5.2.1 bits=64 build=d6ed09173b889769`。CPU 阶段可见 GPU 数量为 2。

## 验收总览

| 检查 | 状态 |
| --- | --- |
| Go 静态检查 | PASS |
| Go race 检查及 1,000 路 SSE 断连 | PASS |
| Exp 1 压测与 pprof 采集 | PASS |
| Exp 3 Redis 限流和缓存 | PASS |
| Worker 崩溃恢复预演和 DLQ | PASS |
| CPU 上游故障预演 | PASS |
| 固定种子负载生成 | PASS |
| CPU 服务清理 | PASS |
| Exp 1 CPU SSE 满载入口 P99（含 Redis 限流） | 4.36 ms，13463.03 req/s |
| Exp 2A 双 A100 多轮路由 | PASS |
| Exp 2B 双 A100 热点路由 | FAIL |
| Exp 4 双 A100 混沌 | PASS |
| 双 A100 推理网关入口 P99 < 2 ms | FAIL（11/18 组） |

此前在 1 核实例上，64 并发优化路径的入口 P99 为 91.45 ms。下文的 CPU 性能数据来自本次 16 核复测。
同一台 16 核实例使用原 Python 短连接发压器时，入口 P99 为 29.58 ms。

## Exp 1 · CPU 网关性能

SSE 微基准每次转发 24 个内容帧和结束帧，表中取三次运行的中位数。

| 路径 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| v0_naive | 46781 | 65896 | 503 |
| v1_optimized | 3384 | 392 | 10 |

每次操作的分配字节下降 99.41%，分配次数下降 98.01%。

| 副本数 | 完整评分 ns/op | 溢出选择 ns/op |
| ---: | ---: | ---: |
| 2 | 3546.00 | 4.82 |
| 16 | 4450.00 | 27.08 |
| 64 | 7491.00 | 27.28 |
| 256 | 19386.00 | 27.64 |

两节点使用精确最小负载溢出。16、64 和 256 节点的溢出选择使用常数时间的双采样，完整前缀评分仍会遍历候选副本。

高并发网络实验使用 CPU SSE stub。客户端、网关、Redis 和两个 stub 共享容器 CPU 配额。入口计时覆盖请求解析、限流往返和前缀哈希，完整评分另由上表测量。

| 路径 | 完成请求 | 成功 req/s | 客户端 TTFT P50 / P99 ms | 网关入口 P50 / P99 ms | GC STW P99 桶上界 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | 1200/1200 | 14148.50 | 1.21 / 29.40 | — / — | — |
| v0_naive | 1200/1200 | 11368.93 | 3.10 / 10.10 | 1.67 / 6.01 | 0.3932 |
| v1_optimized | 1200/1200 | 13463.03 | 2.55 / 6.40 | 1.92 / 4.36 | 0.3932 |

性能原始数据包含 `exp1_routing.txt`、`exp1_sse_bench.txt`、`exp1_sse.json` 以及两种代理路径的 CPU、heap、mutex 二进制剖面和 Top 15 文本。

本次网络实测由 Go 通过 HTTP/1.1 长连接发压。此前单核记录使用 Python 发压，两者的数值保留为各自环境的实测。

独立高并发剖面中，Go runtime 记录的 mutex 事件累计等待时间为 `v0_naive` 59.31ms、`v1_optimized` 29.87ms。剖面覆盖网关进程内的全部锁和 pprof 处理。

断连测试启动 1000 路 SSE，上游确认取消 1000 路，剩余活跃请求 0。退出后 goroutine 数从 2 回到 2。

## Exp 3 · 真实 Redis

200 并发时 RPM 接受 20、拒绝 180、超发 0。TPM 接受 1、拒绝 199、超发 0。

同冷 Key 200 个请求合并到 1 次上游调用。20 个短期限请求各自返回 504，最慢 142.0 ms。跨租户同请求触发 1 次独立上游调用。

HTTP 退款、补扣和断流后的 Redis TPM 余额分别为 968.00、700.02 和 894.02。断流触发了 1 次上游取消。Redis 停机时，24 个请求经本地桶成功。

每个进程先预留本地配额，Redis 可用时再做跨网关原子扣减，超时时沿用已经预留的本地配额。多网关同时降级期间，各实例独立消耗本地配额。上游在取消前未发 usage 时，按预留额度保守结算。

绕过网关直接向 Redis 并发发送 200 次 Lua 调用时，RPM 和 TPM 分别超发 0 和 0。

同一租户在 Redis 暂停前后合计通过 20 次请求，其中 8 次走本地降级，超发 0。

首次请求退出时返回 504，同批调用方仍收到 200，共同使用 1 次上游调用。

## Worker 崩溃恢复 · 无卡预演

使用真实 PostgreSQL/Redis 和 CPU 推理 stub。20 个原始请求加 20 个并发重放产生 20 条数据库任务，其中 20 条完成。强杀前有 4 次工具效果已落盘，步骤尚未提交。恢复用时 9.32 秒。

审计确认 60 次工具效果、0 次重复效果。4 次 HTTP 重试读取了已提交的审计结果。终止任务进入 DLQ 1 次。

已提交的模型步骤及 token 账本随事务恢复。模型完成后、数据库提交前被强杀时，推理调用可能重发。

## CPU 上游故障预演

| 注入 | 熔断 | 无感切换次数 | 摘除后错误率 | 半开恢复 |
| --- | --- | ---: | ---: | --- |
| 强杀 CPU stub | 0.01 s | 3 | 0.00% | PASS |
| 4 秒首字延迟 | 9.01 s | 3 | 0.00% | PASS |

## 路由负载

固定种子 `20261127` 生成 A 的 320 会话、1280 个请求和 B 的 20 份共享文档。A 使用自生成技术问答。token 统计口径为 `Qwen tokenizer.json without chat-template wrappers`。

A 的旧全局屏障让全部会话完成 Turn 0 后才进入下一轮。首轮消息内容累计 718,689 token，含重复租户前缀。流水线允许同时推进不同会话，每个 worker 依次完成四轮、轮间等待 150 ms。泊松时刻安排会话进入队列，16 或 32 的池容量决定实际开始时间。固定对话历史在各策略间复用。

本次 vLLM 日志记录的双卡 KV 容量合计为 675,232 token。累计内容 token 包含重复前缀，逐会话驱逐次数未直接测量。

B 的 doc0 收到 384/480 个请求（80.0%）。其余 19 份文档按 Zipf(1.2) 权重分配 20%，保持突发节奏及固定种子。

## Phase 5 · 真实双 A100 vLLM

原始元数据见 `gpu_hardware.txt`。

```text
index, name, memory.total [MiB], driver_version
0, NVIDIA A100-PCIE-40GB, 40960 MiB, 595.99.02
1, NVIDIA A100-PCIE-40GB, 40960 MiB, 595.99.02
```

原始元数据见 `vllm_version.txt`。

```text
0.24.0
```

双卡入口指标来自响应的 `Server-Timing`，覆盖请求解析、Redis 限流和前缀准备。精确 token 模式还包含 tokenizer 调用。CPU SSE stub 的满载入口 P99 在 Exp 1 单独展示。

| 负载 | 并发 | 策略 / 哈希 | APC 命中率 | TTFT P50/P95/P99 ms | ITL P95 / TPOT P95 ms | Goodput req/s / tok/s | 双卡入口 P99 ms（< 2） |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| A | 16 | round_robin / approx_bytes | 64.27% | 225.95/719.53/884.74 | 74.93 / 27.41 | 9.26 / 591.80 | 1.49（PASS） |
| A | 16 | least_inflight / approx_bytes | 65.50% | 397.62/884.42/1074.87 | 17.55 / 24.93 | 9.45 / 604.11 | 1.69（PASS） |
| A | 16 | consistent_hash / approx_bytes | 76.72% | 173.26/418.90/679.24 | 56.34 / 24.39 | 10.39 / 663.79 | 1.48（PASS） |
| A | 16 | prefix_mesh / approx_bytes | 77.01% | 259.30/509.22/746.14 | 17.59 / 22.29 | 10.79 / 690.31 | 1.67（PASS） |
| A | 16 | prefix_mesh / exact_tokens | 77.08% | 275.09/467.41/641.66 | 18.06 / 22.92 | 10.71 / 685.02 | 78.97（FAIL） |
| A | 32 | round_robin / approx_bytes | 63.63% | 303.09/1203.49/1511.15 | 165.63 / 46.99 | 11.96 / 764.40 | 1.57（PASS） |
| A | 32 | least_inflight / approx_bytes | 65.64% | 601.11/1518.46/1770.22 | 165.11 / 38.63 | 12.77 / 816.79 | 1.73（PASS） |
| A | 32 | consistent_hash / approx_bytes | 76.72% | 354.58/991.63/1452.05 | 107.31 / 37.26 | 14.68 / 938.67 | 1.61（PASS） |
| A | 32 | prefix_mesh / approx_bytes | 75.86% | 553.39/1143.56/1463.89 | 60.49 / 31.36 | 14.97 / 957.37 | 1.60（PASS） |
| A | 32 | prefix_mesh / exact_tokens | 75.64% | 500.99/1211.53/1511.03 | 90.04 / 32.32 | 14.96 / 956.47 | 83.79（FAIL） |
| B | 32 | round_robin / approx_bytes | 90.28% | 62.59/717.46/976.36 | 25.51 / 25.33 | 23.76 / 1519.51 | 2.01（FAIL） |
| B | 32 | least_inflight / approx_bytes | 89.77% | 78.03/668.15/831.17 | 23.06 / 24.07 | 24.92 / 1593.88 | 1.63（PASS） |
| B | 32 | consistent_hash / approx_bytes | 93.58% | 77.56/349.15/578.25 | 29.74 / 26.50 | 23.23 / 1485.16 | 1.90（PASS） |
| B | 32 | prefix_mesh / approx_bytes | 92.80% | 66.30/710.21/770.57 | 23.68 / 21.98 | 26.08 / 1667.81 | 1.76（PASS） |
| B | 48 | round_robin / approx_bytes | 90.33% | 73.57/781.34/1010.36 | 32.34 / 33.80 | 28.67 / 1833.38 | 2.34（FAIL） |
| B | 48 | least_inflight / approx_bytes | 90.28% | 97.65/814.59/1120.00 | 28.75 / 27.63 | 30.86 / 1973.19 | 2.61（FAIL） |
| B | 48 | consistent_hash / approx_bytes | 93.58% | 109.49/630.73/703.14 | 38.41 / 32.82 | 27.39 / 1751.35 | 2.84（FAIL） |
| B | 48 | prefix_mesh / approx_bytes | 90.03% | 97.27/798.37/982.80 | 28.67 / 27.78 | 30.53 / 1952.06 | 2.17（FAIL） |

A 的历次测量使用相同的固定对话内容及策略。以下对照记录从全局屏障改为流水线后的实测差异。

| 并发 | 策略 / 哈希 | APC 命中率：全局屏障 → 流水线 | TTFT P99 ms：全局屏障 → 流水线 |
| ---: | --- | ---: | ---: |
| 16 | round_robin / approx_bytes | 50.74% → 64.27% | 1305.77 → 884.74 |
| 16 | least_inflight / approx_bytes | 44.03% → 65.50% | 1020.50 → 1074.87 |
| 16 | consistent_hash / approx_bytes | 50.25% → 76.72% | 1302.10 → 679.24 |
| 16 | prefix_mesh / approx_bytes | 51.10% → 77.01% | 1109.83 → 746.14 |
| 16 | prefix_mesh / exact_tokens | 50.51% → 77.08% | 1242.52 → 641.66 |
| 32 | round_robin / approx_bytes | 49.54% → 63.63% | 2382.51 → 1511.15 |
| 32 | least_inflight / approx_bytes | 45.55% → 65.64% | 2397.69 → 1770.22 |
| 32 | consistent_hash / approx_bytes | 50.30% → 76.72% | 2404.37 → 1452.05 |
| 32 | prefix_mesh / approx_bytes | 49.15% → 75.86% | 2392.27 → 1463.89 |
| 32 | prefix_mesh / exact_tokens | 47.66% → 75.64% | 2554.45 → 1511.03 |

配对 Bootstrap（10,000 次）按 A 的会话或 B 的每 32 个连续到达请求为一组聚类抽样。区间是候选策略减基线策略。

| 负载和并发 | 候选 / 基线 | 实际命中率差值 pp | P99 TTFT 差值 95% CI ms | Goodput 差值 95% CI req/s |
| --- | --- | ---: | ---: | ---: |
| A 16 | prefix_mesh:approx_bytes / round_robin:approx_bytes | 12.74 | [-224.25, -71.81] | [1.54, 1.54] |
| A 16 | prefix_mesh:approx_bytes / least_inflight:approx_bytes | 11.51 | [-441.25, -193.53] | [1.35, 1.35] |
| A 16 | prefix_mesh:approx_bytes / consistent_hash:approx_bytes | 0.29 | [-42.41, 150.72] | [0.41, 0.41] |
| A 16 | prefix_mesh:exact_tokens / prefix_mesh:approx_bytes | 0.06 | [-204.24, 10.42] | [-0.08, -0.08] |
| A 32 | prefix_mesh:approx_bytes / round_robin:approx_bytes | 12.24 | [-166.75, 88.94] | [3.02, 3.02] |
| A 32 | prefix_mesh:approx_bytes / least_inflight:approx_bytes | 10.23 | [-457.41, -170.35] | [2.20, 2.20] |
| A 32 | prefix_mesh:approx_bytes / consistent_hash:approx_bytes | -0.86 | [-145.61, 174.86] | [0.29, 0.29] |
| A 32 | prefix_mesh:exact_tokens / prefix_mesh:approx_bytes | -0.22 | [-97.41, 158.59] | [-0.02, -0.02] |
| B 32 | prefix_mesh:approx_bytes / round_robin:approx_bytes | 2.52 | [-318.26, 51.72] | [2.32, 2.32] |
| B 32 | prefix_mesh:approx_bytes / least_inflight:approx_bytes | 3.03 | [-288.17, 94.47] | [1.16, 1.16] |
| B 32 | prefix_mesh:approx_bytes / consistent_hash:approx_bytes | -0.78 | [-116.49, 366.73] | [2.85, 2.85] |
| B 48 | prefix_mesh:approx_bytes / round_robin:approx_bytes | -0.30 | [-27.55, 447.36] | [1.86, 1.86] |
| B 48 | prefix_mesh:approx_bytes / least_inflight:approx_bytes | -0.25 | [-301.84, 94.27] | [-0.33, -0.33] |
| B 48 | prefix_mesh:approx_bytes / consistent_hash:approx_bytes | -3.55 | [-381.27, 421.82] | [3.13, 3.13] |

各组仅实测一次。请求重采样沿用各组实测墙钟时长。当各组全部请求满足 SLO 且分组大小相同，Goodput 区间会退化为单点。跨次运行的吞吐波动未测量。

Exp 2B 的分卡实测按 GPU 0 / GPU 1 展示。旧 Top-2 负载在一致性哈希下的前缀查询 token 占比为 47.8% / 52.2%。

| 并发 | 策略 | 成功请求占比 | 前缀查询 token 占比 |
| ---: | --- | ---: | ---: |
| 32 | consistent_hash | 15.4% / 84.6% | 20.9% / 79.1% |
| 32 | prefix_mesh | 49.6% / 50.4% | 51.0% / 49.0% |
| 48 | consistent_hash | 15.4% / 84.6% | 20.9% / 79.1% |
| 48 | prefix_mesh | 49.4% / 50.6% | 50.1% / 49.9% |

两档并发下，PrefixMesh 分散了单卡热点并提高了 Goodput 点估计。一致性哈希的 APC 命中率更高，TTFT P99 点估计更低。联合性能门槛未通过。

真实混沌场景 `crash` 的结果为 PASS。完整计数与审计见 `exp4_gpu_chaos.json`。
熔断摘除用时 0.86 秒，首字前切换 3 次，摘除后错误率 0.00%，半开后恢复为 PASS。

真实混沌场景 `gray` 的结果为 PASS。完整计数与审计见 `exp4_gpu_chaos.json`。
熔断摘除用时 9.71 秒，首字前切换 3 次，摘除后错误率 0.00%，半开后恢复为 PASS。

真实混沌场景 `worker` 的结果为 PASS。完整计数与审计见 `exp4_gpu_chaos.json`。
PostgreSQL 共 20 条任务，20 条成功。审计记录 60 次工具效果，重复执行 0 次，恢复用时 13.65 秒。
自动工具选择的首次试验中，模型将三个工具合并调用，实际完成 2 轮。首次记录见 `exp4_gpu_chaos_auto.json`。
顺序复核约束每轮一个具名工具，实测模型轮数为 4–4，包含最终回答。

双卡服务清理为 PASS。显存与计算进程查询见 `gpu_cleanup.txt`。
测试前显存为 GPU 0 0 MiB、GPU 1 0 MiB。
清理后显存为 GPU 0 0 MiB、GPU 1 0 MiB。

## 复现

从服务器项目根目录执行相应阶段。总控脚本会保存结果并停止本项目服务。

```bash
python3 scripts/run_prefixmesh_suite.py --phase cpu
python3 scripts/run_prefixmesh_suite.py --phase gpu
python3 scripts/run_prefixmesh_suite.py --phase gpu-routing
```

本机默认服务只绑定回环地址。部署到共享环境时，入口需要由认证代理提供可信租户标识，PostgreSQL 需要换用部署环境的凭据。
