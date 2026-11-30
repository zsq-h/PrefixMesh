import json
import re
import statistics

from common import RESULTS


def read(name):
    path = RESULTS / name
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def status(passed):
    return "PASS" if passed else "FAIL"


def fmt(value, digits=2):
    return "—" if value is None else f"{value:.{digits}f}"


def benchmark_rows(name):
    path = RESULTS / name
    rows = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            match = re.match(r"^(Benchmark\S+)\s+\d+\s+([\d.]+) ns/op\s+(\d+) B/op\s+(\d+) allocs/op", line)
            if match:
                name = re.sub(r"-\d+$", "", match[1])
                rows.setdefault(name, []).append([float(value) for value in match.groups()[1:]])
    return {name: [statistics.median(col) for col in zip(*measurements)] for name, measurements in rows.items()}


def main():
    hardware = read("cpu_environment.json")
    cpu = read("cpu_suite_status.json")
    gpu = read("gpu_suite_status.json")
    routing_rerun = read("gpu_routing_rerun_status.json")
    lines = ["# PrefixMesh 实测报告", ""]
    if hardware:
        lines += [
            f"最近 CPU 验收时间为 {hardware['time_local']}（{hardware['timezone']}）。"
            f"实例运行 {hardware['os']}，CPU 为 {hardware['cpu_model']}，"
            f"容器配额 {hardware['cpu_quota_cores']} 核、内存 {hardware['memory_limit_gib']:.1f} GiB。"
            f"数据盘总容量 {hardware['data_disk_gib']:.1f} GiB。",
            "",
            f"工具链使用 `{hardware['go']}`、`{hardware['postgresql']}` 和 `{hardware['redis']}`。"
            f"CPU 阶段可见 GPU 数量为 {hardware['gpu_count']}。",
            "",
        ]
    lines += ["## 验收总览", "", "| 检查 | 状态 |", "| --- | --- |"]
    for key, label in (
        ("vet", "Go 静态检查"), ("race", "Go race 检查及 1,000 路 SSE 断连"),
        ("exp1", "Exp 1 压测与 pprof 采集"),
        ("exp3", "Exp 3 Redis 限流和缓存"), ("worker", "Worker 崩溃恢复预演和 DLQ"),
        ("stub_chaos", "CPU 上游故障预演"), ("workloads", "固定种子负载生成"), ("cleanup", "CPU 服务清理"),
    ):
        if key in cpu:
            lines.append(f"| {label} | {status(cpu[key] == 0)} |")
    paths = read("exp1_sse.json").get("paths", {})
    if "v1_optimized" in paths:
        cpu_ingress = paths["v1_optimized"]["summary"]
        lines.append(f"| Exp 1 CPU SSE 满载入口 P99（含 Redis 限流） | "
                     f"{fmt(cpu_ingress['ingress_p99_ms'])} ms，{fmt(cpu_ingress['rps'])} req/s |")
    exp2_a, exp2_b, exp4 = [read(name) for name in ("exp2A_routing.json", "exp2B_routing.json", "exp4_gpu_chaos.json")]
    for label, record in (("Exp 2A 双 A100 多轮路由", exp2_a), ("Exp 2B 双 A100 热点路由", exp2_b), ("Exp 4 双 A100 混沌", exp4)):
        lines.append(f"| {label} | {'待双 A100' if not record else status(record.get('pass', all(item.get('pass', False) for item in record.values() if isinstance(item, dict))))} |")
    gpu_trials = exp2_a.get("runs", []) + exp2_b.get("runs", [])
    if gpu_trials:
        ingress = [row.get("gateway_ingress_ms_p99") for row in gpu_trials]
        passed = sum(value is not None and value < 2 for value in ingress)
        lines.append(f"| 双 A100 推理网关入口 P99 < 2 ms | {status(passed == len(ingress))}（{passed}/{len(ingress)} 组） |")
    prior = read("cpu_1core_baseline.json")
    if prior and hardware.get("cpu_quota_cores", 0) > 1:
        lines += ["", f"此前在 {prior['cpu_quota_cores']:.0f} 核实例上，64 并发优化路径的入口 P99 为 "
                  f"{fmt(prior['ingress_p99_ms'])} ms。下文的 CPU 性能数据来自本次 {hardware['cpu_quota_cores']:.0f} 核复测。"]
        fresh = read("cpu_16core_fresh_conn_baseline.json")
        if fresh:
            lines.append(f"同一台 16 核实例使用原 Python 短连接发压器时，入口 P99 为 {fmt(fresh['ingress_p99_ms'])} ms。")
    framing = benchmark_rows("exp1_sse_bench.txt")
    routing = benchmark_rows("exp1_routing.txt")
    if framing and routing:
        lines += ["", "## Exp 1 · CPU 网关性能", "",
                  "SSE 微基准每次转发 24 个内容帧和结束帧，表中取三次运行的中位数。", "",
                  "| 路径 | ns/op | B/op | allocs/op |", "| --- | ---: | ---: | ---: |"]
        for route in ("v0_naive", "v1_optimized"):
            row = framing.get(f"BenchmarkSSE/{route}")
            if row:
                lines.append(f"| {route} | {fmt(row[0], 0)} | {fmt(row[1], 0)} | {fmt(row[2], 0)} |")
        original, optimized = (framing[f"BenchmarkSSE/{route}"] for route in ("v0_naive", "v1_optimized"))
        bytes_drop, alloc_drop = (100 * (a - b) / a for a, b in zip(original[1:], optimized[1:]))
        lines += ["", f"每次操作的分配字节下降 {bytes_drop:.2f}%，分配次数下降 {alloc_drop:.2f}%。",
                  "", "| 副本数 | 完整评分 ns/op | 溢出选择 ns/op |",
                  "| ---: | ---: | ---: |"]
        for n in (2, 16, 64, 256):
            lines.append(f"| {n} | {fmt(routing[f'BenchmarkRouting/N{n}/Full'][0])} | {fmt(routing[f'BenchmarkRouting/N{n}/Overflow'][0])} |")
        lines += ["", "两节点使用精确最小负载溢出。16、64 和 256 节点的溢出选择使用常数时间的双采样，完整前缀评分仍会遍历候选副本。",
                  "", "高并发网络实验使用 CPU SSE stub。客户端、网关、Redis 和两个 stub 共享容器 CPU 配额。入口计时覆盖请求解析、限流往返和前缀哈希，完整评分另由上表测量。",
                  "", "| 路径 | 完成请求 | 成功 req/s | 客户端 TTFT P50 / P99 ms | 网关入口 P50 / P99 ms | GC STW P99 桶上界 ms |",
                  "| --- | ---: | ---: | ---: | ---: | ---: |"]
        for name, result in paths.items():
            row = result["summary"]
            lines.append(f"| {name} | {row['completed']}/{row['requests']} | {fmt(row['rps'])} | "
                         f"{fmt(row['ttft_p50_ms'])} / {fmt(row['ttft_p99_ms'])} | "
                         f"{fmt(row['ingress_p50_ms'])} / {fmt(row['ingress_p99_ms'])} | "
                         f"{fmt(row.get('gc_stw', {}).get('p99_upper_bound_ms'), 4)} |")
        lines += ["", "性能原始数据包含 `exp1_routing.txt`、`exp1_sse_bench.txt`、`exp1_sse.json` 以及两种代理路径的 CPU、heap、mutex 二进制剖面和 Top 15 文本。"]
        if read("exp1_sse.json").get("load_client"):
            lines += ["", "本次网络实测由 Go 通过 HTTP/1.1 长连接发压。此前单核记录使用 Python 发压，两者的数值保留为各自环境的实测。"]
        contention = {}
        for path in ("v0_naive", "v1_optimized"):
            profile = RESULTS / f"{path}.http.mutex.top15.txt"
            if profile.is_file():
                match = re.search(r"of (\S+) total", profile.read_text(encoding="utf-8"))
                if match:
                    contention[path] = match[1]
        if len(contention) == 2:
            lines += ["", f"独立高并发剖面中，Go runtime 记录的 mutex 事件累计等待时间为 "
                      f"`v0_naive` {contention['v0_naive']}、`v1_optimized` {contention['v1_optimized']}。"
                      "剖面覆盖网关进程内的全部锁和 pprof 处理。"]

    race_file = RESULTS / "go_test_race.txt"
    if race_file.exists():
        race = re.search(r"baseline=(\d+) final=(\d+) active=(\d+) upstream_started=(\d+) upstream_canceled=(\d+)",
                         race_file.read_text(encoding="utf-8"))
        if race:
            lines += ["", f"断连测试启动 {race[4]} 路 SSE，上游确认取消 {race[5]} 路，剩余活跃请求 {race[3]}。"
                       f"退出后 goroutine 数从 {race[1]} 回到 {race[2]}。"]

    exp3 = read("exp3_ratelimit_cache.json")
    if exp3.get("atomic_rpm") and exp3.get("singleflight"):
        rpm, tpm, sf = (exp3[key] for key in ("atomic_rpm", "atomic_tpm", "singleflight"))
        settlement = exp3.get("http_settlement", {})
        outage = exp3.get("redis_offline", {})
        lines += ["", "## Exp 3 · 真实 Redis", "",
            f"200 并发时 RPM 接受 {rpm['accepted']}、拒绝 {rpm['rejected']}、超发 {rpm['overshoot']}。"
            f"TPM 接受 {tpm['accepted']}、拒绝 {tpm['rejected']}、超发 {tpm['overshoot']}。",
            "",
            f"同冷 Key {sf['total_waiters']} 个请求合并到 {int(sf['upstream_calls'])} 次上游调用。"
            f"{sf['short_waiters_504']} 个短期限请求各自返回 504，最慢 {sf['short_waiter_max_ms']:.1f} ms。"
            f"跨租户同请求触发 {int(sf['cross_tenant_added_calls'])} 次独立上游调用。",
            "",
            f"HTTP 退款、补扣和断流后的 Redis TPM 余额分别为 {fmt(settlement.get('refund_balance'))}、"
            f"{fmt(settlement.get('overage_balance'))} 和 {fmt(settlement.get('disconnect_balance'))}。"
            f"断流触发了 {int(settlement.get('upstream_cancel_count', 0))} 次上游取消。"
            f"Redis 停机时，{outage.get('success', 0)} 个请求经本地桶成功。",
            "",
            "每个进程先预留本地配额，Redis 可用时再做跨网关原子扣减，超时时沿用已经预留的本地配额。"
            "多网关同时降级期间，各实例独立消耗本地配额。"
            "上游在取消前未发 usage 时，按预留额度保守结算。",
        ]
        lua = exp3.get("raw_redis_atomicity")
        if lua:
            lines += ["", f"绕过网关直接向 Redis 并发发送 200 次 Lua 调用时，RPM 和 TPM 分别超发 "
                      f"{lua['rpm']['overshoot']} 和 {lua['tpm']['overshoot']}。"]
        mixed = exp3.get("mixed_path")
        if mixed:
            lines += ["", f"同一租户在 Redis 暂停前后合计通过 {mixed['total_admissions']} 次请求，"
                      f"其中 {int(mixed['local_admissions'])} 次走本地降级，超发 {mixed['overshoot']}。"]
        owner = exp3.get("owner_timeout")
        if owner:
            lines += ["", f"首次请求退出时返回 {owner['owner_http_status']}，同批调用方仍收到 {owner['follower_http_status']}，共同使用 {int(owner['upstream_calls'])} 次上游调用。"]

    recovery = read("cpu_worker_rehearsal.json")
    if recovery.get("worker"):
        work = recovery["worker"]
        lines += ["", "## Worker 崩溃恢复 · 无卡预演", "",
                  f"使用真实 PostgreSQL/Redis 和 CPU 推理 stub。20 个原始请求加 20 个并发重放产生"
                  f" {work['database_rows']} 条数据库任务，其中 {work['statuses'].get('SUCCEEDED', 0)} 条完成。"
                  f"强杀前有 {work['tool_effects_committed_before_kill']} 次工具效果已落盘，步骤尚未提交。"
                  f"恢复用时 {work['recovery_elapsed_s']:.2f} 秒。",
                  "",
                  f"审计确认 {work['tool_effects_audit_rows']} 次工具效果、{work['duplicate_tool_effects']} 次重复效果。"
                  f"{work['tool_http_replays_served_from_audit']} 次 HTTP 重试读取了已提交的审计结果。"
                  f"终止任务进入 DLQ {recovery.get('dlq', {}).get('dead_letter_entries', 0)} 次。",
                  "",
                  "已提交的模型步骤及 token 账本随事务恢复。模型完成后、数据库提交前被强杀时，推理调用可能重发。"]
    stub = read("cpu_upstream_chaos.json")
    if stub:
        lines += ["", "## CPU 上游故障预演", "", "| 注入 | 熔断 | 无感切换次数 | 摘除后错误率 | 半开恢复 |",
                  "| --- | --- | ---: | ---: | --- |"]
        for key, label in (("crash", "强杀 CPU stub"), ("gray", "4 秒首字延迟")):
            item = stub.get(key, {})
            if item:
                lines.append(f"| {label} | {fmt(item['ejection_elapsed_s'])} s | {int(item['failovers'])} | "
                             f"{fmt(item['post_ejection_error_rate'] * 100)}% | {status(item['pass'])} |")

    manifest = read("gpu_workloads_manifest.json") or read("cpu_workloads_manifest.json")
    if manifest:
        workload_a, workload_b = manifest["A"], manifest["B"]
        lines += ["", "## 路由负载", "",
            f"固定种子 `{manifest['seed']}` 生成 A 的 {manifest['A']['sessions']} 会话、"
            f"{manifest['A']['requests']} 个请求和 B 的 {manifest['B']['documents']} 份共享文档。"
            f"A 使用自生成技术问答。token 统计口径为 `{manifest['token_count_method']}`。"]
        if "turn0_content_tokens_sum" in workload_a:
            lines += ["", f"A 的旧全局屏障让全部会话完成 Turn 0 后才进入下一轮。首轮消息内容累计 "
                      f"{workload_a['turn0_content_tokens_sum']:,} token，含重复租户前缀。"
                      "流水线允许同时推进不同会话，每个 worker 依次完成四轮、轮间等待 150 ms。"
                      "泊松时刻安排会话进入队列，16 或 32 的池容量决定实际开始时间。固定对话历史在各策略间复用。"]
            caps = read("gpu_routing_kv_capacity.json").get("kv_capacity_tokens_by_node")
            if caps:
                lines += ["", f"本次 vLLM 日志记录的双卡 KV 容量合计为 {sum(caps):,} token。"
                          "累计内容 token 包含重复前缀，逐会话驱逐次数未直接测量。"]
        if "hot_request_count" in workload_b:
            lines += ["", f"B 的 doc0 收到 {workload_b['hot_request_count']}/{workload_b['requests']} 个请求"
                      f"（{workload_b['hot_request_fraction']:.1%}）。其余 19 份文档按 "
                      f"Zipf({workload_b['tail_zipf_exponent']}) 权重分配 20%，保持突发节奏及固定种子。"]
        elif "observed_top2_fraction" in workload_b:
            lines += ["", f"旧 B 采用 Top-2 热点，实测 Top-2 占请求的 {workload_b['observed_top2_fraction']:.1%}。"]
    if not (exp2_a or exp2_b or exp4):
        lines += ["", "## Phase 5 · 待硬件", "",
                  "双 A100 GPU 路由结果、真实 vLLM 前缀命中率、配对 Bootstrap 置信区间以及双卡故障审计均待实测。"]
    else:
        lines += ["", "## Phase 5 · 真实双 A100 vLLM", ""]
        for name in ("gpu_hardware.txt", "vllm_version.txt"):
            if (RESULTS / name).is_file():
                data = (RESULTS / name).read_text(encoding="utf-8").strip()
                lines += [f"原始元数据见 `{name}`。", "", "```text", data, "```", ""]
        lines += ["双卡入口指标来自响应的 `Server-Timing`，覆盖请求解析、Redis 限流和前缀准备。"
                  "精确 token 模式还包含 tokenizer 调用。CPU SSE stub 的满载入口 P99 在 Exp 1 单独展示。", "",
                  "| 负载 | 并发 | 策略 / 哈希 | APC 命中率 | TTFT P50/P95/P99 ms | ITL P95 / TPOT P95 ms | Goodput req/s / tok/s | 双卡入口 P99 ms（< 2） |",
                  "| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |"]
        for workload, result in (("A", exp2_a), ("B", exp2_b)):
            for item in result.get("runs", []):
                values = "/".join(fmt(item["ttft_ms"][n]) for n in ("0.5", "0.95", "0.99"))
                ingress = item.get("gateway_ingress_ms_p99")
                lines.append(f"| {workload} | {item['concurrency']} | {item['policy']} / {item['hash']} | {item['prefix_hit_rate_percent']:.2f}% | "
                             f"{values} | {fmt(item['itl_ms']['0.95'])} / {fmt(item['tpot_ms']['0.95'])} | "
                             f"{fmt(item['goodput_req_s'])} / {fmt(item['goodput_tok_s'])} | "
                             f"{fmt(ingress)}（{status(ingress is not None and ingress < 2)}） |")
        previous = read("routing_previous_design.json")
        if previous.get("A") and exp2_a.get("bootstrap_unit") == "session":
            old_rows = {(r["concurrency"], r["policy"], r["hash"]): r for r in previous["A"]}
            lines += ["", "A 的历次测量使用相同的固定对话内容及策略。以下对照记录从全局屏障改为流水线后的实测差异。", "",
                      "| 并发 | 策略 / 哈希 | APC 命中率：全局屏障 → 流水线 | TTFT P99 ms：全局屏障 → 流水线 |",
                      "| ---: | --- | ---: | ---: |"]
            for row in exp2_a["runs"]:
                key = (row["concurrency"], row["policy"], row["hash"])
                if key in old_rows:
                    old = old_rows[key]
                    lines.append(f"| {key[0]} | {key[1]} / {key[2]} | "
                                 f"{old['prefix_hit_rate_percent']:.2f}% → {row['prefix_hit_rate_percent']:.2f}% | "
                                 f"{fmt(old['ttft_ms']['0.99'])} → {fmt(row['ttft_ms']['0.99'])} |")
        grouping_b = "每 32 个连续到达请求为一组" if exp2_b.get("bootstrap_unit") == "arrival_block" else "文档"
        lines += ["", f"配对 Bootstrap（10,000 次）按 A 的会话或 B 的{grouping_b}聚类抽样。"
                  "区间是候选策略减基线策略。", "",
                  "| 负载和并发 | 候选 / 基线 | 实际命中率差值 pp | P99 TTFT 差值 95% CI ms | Goodput 差值 95% CI req/s |",
                  "| --- | --- | ---: | ---: | ---: |"]
        for workload, result in (("A", exp2_a), ("B", exp2_b)):
            for item in result.get("comparisons", []):
                t = ", ".join(fmt(value) for value in item["p99_ttft_delta_ms_95ci"])
                g = ", ".join(fmt(value) for value in item["goodput_req_s_delta_95ci"])
                lines.append(f"| {workload} {item['concurrency']} | {item['candidate']} / {item['baseline']} | "
                             f"{item['real_prefix_hit_rate_delta_pp']:.2f} | [{t}] | [{g}] |")
        if any(c["goodput_req_s_delta_95ci"][0] == c["goodput_req_s_delta_95ci"][1]
               for result in (exp2_a, exp2_b) for c in result.get("comparisons", [])):
            lines += ["", "各组仅实测一次。请求重采样沿用各组实测墙钟时长。"
                      "当各组全部请求满足 SLO 且分组大小相同，Goodput 区间会退化为单点。"
                      "跨次运行的吞吐波动未测量。"]
        placement = [row for row in exp2_b.get("runs", []) if row["policy"] in ("consistent_hash", "prefix_mesh")]
        if placement:
            routing_placement = "Exp 2B 的分卡实测按 GPU 0 / GPU 1 展示。"
            old_hash = next((r for r in previous.get("B", []) if r["policy"] == "consistent_hash"), None)
            if old_hash:
                counts = old_hash["queries_by_node"]
                share = " / ".join(f"{value/sum(counts):.1%}" for value in counts)
                routing_placement += f"旧 Top-2 负载在一致性哈希下的前缀查询 token 占比为 {share}。"
            lines += ["", routing_placement, "",
                      "| 并发 | 策略 | 成功请求占比 | 前缀查询 token 占比 |",
                      "| ---: | --- | ---: | ---: |"]
            for row in placement:
                shares = [" / ".join(f"{n/sum(counts):.1%}" for n in counts) if counts and sum(counts) > 0 else "—"
                          for counts in (row.get("successful_requests_by_node"), row["queries_by_node"])]
                lines.append(f"| {row['concurrency']} | {row['policy']} | {shares[0]} | {shares[1]} |")
            by_policy = {(row["concurrency"], row["policy"]): row for row in placement}
            comparisons = [(by_policy.get((c, "consistent_hash")), by_policy.get((c, "prefix_mesh"))) for c in (32, 48)]
            if all(old and new and new["goodput_req_s"] > old["goodput_req_s"]
                   and new["ttft_ms"]["0.99"] > old["ttft_ms"]["0.99"] for old, new in comparisons):
                lines += ["", "两档并发下，PrefixMesh 分散了单卡热点并提高了 Goodput 点估计。"
                          "一致性哈希的 APC 命中率更高，TTFT P99 点估计更低。联合性能门槛未通过。"]
        for key, item in exp4.items():
            if isinstance(item, dict):
                lines += ["", f"真实混沌场景 `{key}` 的结果为 {status(item.get('pass', False))}。完整计数与审计见 `exp4_gpu_chaos.json`。"]
                if key in ("crash", "gray") and "ejection_elapsed_s" in item:
                    lines.append(f"熔断摘除用时 {fmt(item['ejection_elapsed_s'])} 秒，首字前切换 "
                                 f"{int(item['transparent_failover_attempts'])} 次，摘除后错误率 "
                                 f"{100 * item['post_ejection_error_rate']:.2f}%，"
                                 f"半开后恢复为 {status(item['recovered_closed'])}。")
                if key == "worker" and "statuses" in item:
                    lines.append(f"PostgreSQL 共 {item['database_rows']} 条任务，{item['statuses'].get('SUCCEEDED', 0)} 条成功。"
                                 f"审计记录 {item['tool_effects_audit_rows']} 次工具效果，"
                                 f"重复执行 {item['duplicate_tool_effects']} 次，"
                                 f"恢复用时 {fmt(item['recovery_elapsed_s'])} 秒。")
                    if item.get("tool_sequence"):
                        auto = read("exp4_gpu_chaos_auto.json").get("worker")
                        if auto:
                            lines.append(f"自动工具选择的首次试验中，模型将三个工具合并调用，实际完成 "
                                         f"{auto['min_llm_turns']} 轮。首次记录见 `exp4_gpu_chaos_auto.json`。")
                        lines.append(f"顺序复核约束每轮一个具名工具，实测模型轮数为 "
                                     f"{item['min_llm_turns']}–{item['max_llm_turns']}，包含最终回答。")
                if item.get("error"):
                    lines.append(f"运行错误记录于 `gpu_chaos.txt`。")
        cleanup = routing_rerun.get("cleanup", gpu.get("cleanup"))
        if cleanup is not None:
            lines += ["", f"双卡服务清理为 {status(cleanup == 0)}。显存与计算进程查询见 `gpu_cleanup.txt`。"]
            for name, label in (("gpu_memory_baseline.csv", "测试前"), ("gpu_memory_after.csv", "清理后")):
                path = RESULTS / name
                if path.is_file():
                    memory = [f"GPU {idx.strip()} {mib.strip()} MiB" for idx, mib in
                              (row.split(",") for row in path.read_text().splitlines() if "," in row)]
                    lines.append(f"{label}显存为 " + "、".join(memory) + "。")
    lines += [
        "", "## 复现", "",
        "从服务器项目根目录执行相应阶段。总控脚本会保存结果并停止本项目服务。", "",
        "```bash",
        "python3 scripts/run_prefixmesh_suite.py --phase cpu",
        "python3 scripts/run_prefixmesh_suite.py --phase gpu",
        "python3 scripts/run_prefixmesh_suite.py --phase gpu-routing",
        "```", "",
        "本机默认服务只绑定回环地址。部署到共享环境时，入口需要由认证代理提供可信租户标识，PostgreSQL 需要换用部署环境的凭据。",
    ]
    (RESULTS / "REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(RESULTS / "REPORT.md")


if __name__ == "__main__":
    main()

