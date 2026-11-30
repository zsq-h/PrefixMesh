import argparse
import concurrent.futures
import gzip
import hashlib
import json
from collections import Counter
from pathlib import Path
import time

from common import ADMIN, GATEWAY, NODES, ROOT, counter, metrics, quantile, request, run, sample_stream, stop_named, write_json

TURN_GAP_S = 0.15

STRATEGIES = [
    ("round_robin", "approx_bytes"), ("least_inflight", "approx_bytes"),
    ("consistent_hash", "approx_bytes"), ("prefix_mesh", "approx_bytes"), ("prefix_mesh", "exact_tokens"),
]


def reset():
    for node in NODES:
        code, _, _, _ = request(node, "POST", "/reset_prefix_cache")
        if code != 200:
            raise RuntimeError(f"{node} reset_prefix_cache HTTP {code}")
    code, _, _, _ = request(ADMIN, "POST", "/admin/reset_index")
    if code != 204:
        raise RuntimeError(f"gateway index reset HTTP {code}")


def counters():
    return [metrics(node) for node in NODES]


def diff(before, after):
    samples = []
    for a, b in zip(before, after):
        row = {}
        for name in ("hits", "queries"):
            metric = f"vllm:prefix_cache_{name}_total"
            row[name] = {"before": counter(a, metric), "after": counter(b, metric)}
        successful = "vllm:request_success_total"
        if any(key == successful or key.startswith(successful + "{") for key in b):
            row["successful_requests"] = {"before": counter(a, successful), "after": counter(b, successful)}
        samples.append(row)
    hits = [row["hits"]["after"] - row["hits"]["before"] for row in samples]
    queries = [row["queries"]["after"] - row["queries"]["before"] for row in samples]
    if sum(queries) <= 0 or any(a < 0 or b < a for a, b in zip(hits, queries)):
        raise RuntimeError(f"invalid live prefix-cache counters hits={hits}, queries={queries}")
    result = {"hits_by_node": hits, "queries_by_node": queries, "counter_samples_by_node": samples,
              "prefix_hit_rate_percent": 100 * sum(hits) / sum(queries)}
    if all("successful_requests" in row for row in samples):
        successful = [row["successful_requests"] for row in samples]
        result["successful_requests_by_node"] = [row["after"] - row["before"] for row in successful]
    return result


def make_request(row, policy, concurrency, released):
    payload = {"model": "Qwen2.5-7B-Instruct", "messages": row["messages"], "temperature": 0,
               "stream": True, "max_tokens": 64, "stream_options": {"include_usage": True}}
    if row.get("tools"):
        payload.update(tools=row["tools"], tool_choice="auto")
    headers = {"X-Router-Policy": policy, "X-Session-ID": row["affinity"], "X-Tenant-ID": row["tenant"],
               "X-Request-ID": row["id"], "X-TTFT-Timeout-Ms": "120000"}
    return {"id": row["id"], "cluster": row["cluster"], "concurrency": concurrency,
            "paired_group": row.get("burst", row["cluster"]),
            **({"turn": row["turn"]} if "turn" in row else {}),
            "client_queue_ms": max(0, (time.perf_counter() - released) * 1000),
            **sample_stream(GATEWAY, payload, headers, timeout=190)}


def session_jobs(rows):
    grouped = {}
    for row in rows:
        grouped.setdefault(row["cluster"], []).append(row)
    jobs = []
    for session, rows_for_session in grouped.items():
        turns = sorted(rows_for_session, key=lambda row: row["turn"])
        if [turn["turn"] for turn in turns] != [0, 1, 2, 3]:
            raise ValueError(f"session {session} must have turns 0 through 3 exactly once")
        jobs.append((turns[0]["offset"], turns))
    return jobs


def execute_job(rows, policy, concurrency, released):
    completed = []
    for i, row in enumerate(rows):
        if i:
            released = time.perf_counter() + TURN_GAP_S
            time.sleep(max(0, released - time.perf_counter()))
        completed.append(make_request(row, policy, concurrency, released))
    return completed


def launch(rows, strategy, concurrency, rate, workload):
    policy, mode = strategy
    jobs = session_jobs(rows) if workload == "A" else [(row["offset"], [row]) for row in rows]
    stop_named("gateway")
    run("scripts/start_gpu_services.sh", {"PREFIXMESH_HASH": mode, "PREFIXMESH_ROUTING_ONLY": "1"})
    reset()
    before = counters()
    start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = []
        for offset, job in sorted(jobs, key=lambda item: item[0]):
            release = start + offset / rate
            time.sleep(max(0, release - time.perf_counter()))
            futures.append(pool.submit(execute_job, job, policy, concurrency, release))
        records = [row for future in futures for row in future.result()]
    wall = time.perf_counter() - start
    # vLLM logs aggregate counters asynchronously.
    after = counters()
    stable = 0
    for _ in range(6):
        time.sleep(.5)
        next_metrics = counters()
        unchanged = all(
            counter(a, f"vllm:prefix_cache_{metric}_total") == counter(b, f"vllm:prefix_cache_{metric}_total")
            for a, b in zip(after, next_metrics) for metric in ("hits", "queries")
        )
        idle = all(counter(b, f"vllm:num_requests_{metric}") == 0
                   for b in next_metrics for metric in ("running", "waiting"))
        stable = stable + 1 if unchanged and idle else 0
        after = next_metrics
        if stable == 2:
            break
    cache = diff(before, after)
    ttft = [row["ttft_s"] * 1000 for row in records if row.get("done") and row.get("ttft_s") is not None]
    itl = [v * 1000 for row in records if row.get("done") for v in row.get("itl_s", [])]
    tpot = [row["tpot_s"] * 1000 for row in records if row.get("done") and row.get("tpot_s") is not None]
    for row in records:
        row["good"] = bool(row.get("done") and row.get("ttft_s") is not None and row["ttft_s"] <= 3.0
                           and (row.get("tpot_s") is None or row["tpot_s"] <= .08))
    good = [row for row in records if row["good"]]
    total = sum(row.get("done", False) for row in records)
    return {"policy": policy, "hash": mode, "concurrency": concurrency, "offered_arrivals_per_second": rate,
            "arrival_unit": "session" if workload == "A" else "request",
            "turn_gap_s": TURN_GAP_S if workload == "A" else None, "wall_s": wall,
            "successes": total, "requests": len(records), "ttft_samples": len(ttft),
            "http_status_counts": dict(Counter(row["status"] for row in records)), **cache,
            "ttft_ms": {str(p): quantile(ttft, p) for p in (.5, .95, .99)},
            "itl_ms": {str(p): quantile(itl, p) for p in (.5, .95, .99)},
            "tpot_ms": {str(p): quantile(tpot, p) for p in (.5, .95, .99)},
            "goodput_req_s": len(good) / wall, "goodput_tok_s": sum(row["tokens"] for row in good) / wall,
            "gateway_ingress_ms_p99": quantile([row["ingress_ms"] for row in records if row.get("ingress_ms") is not None], .99),
            "client_queue_ms_p99": quantile([row["client_queue_ms"] for row in records if row.get("turn", 0) == 0], .99),
            "rows": records}


def bootstrap(candidate, baseline, trials=10000):
    import numpy as np
    a, b = ({row["id"]: row for row in run["rows"]} for run in (candidate, baseline))
    ids = sorted(set(a) & set(b))
    groups = {}
    for key in ids:
        groups.setdefault(a[key]["paired_group"], []).append(key)
    if not groups:
        raise RuntimeError("no matched requests")
    rng = np.random.default_rng(20261127)
    clusters = list(groups.values())
    observed_a = np.array([float(a[k]["ttft_s"]) * 1000 for k in ids
                           if a[k].get("done") and b[k].get("done") and a[k].get("ttft_s") is not None and b[k].get("ttft_s") is not None])
    offsets = {key: i for i, key in enumerate(ids)}
    positions = [np.array([offsets[key] for key in cluster]) for cluster in clusters]
    valid = {key: a[key].get("done") and b[key].get("done")
                  and a[key].get("ttft_s") is not None and b[key].get("ttft_s") is not None for key in ids}
    ttft_arrays = [
        np.array([src[key]["ttft_s"] * 1000 if valid[key] else np.nan for key in ids]) for src in (a, b)
    ]
    good = np.array([int(a[k]["good"]) / candidate["wall_s"] - int(b[k]["good"]) / baseline["wall_s"] for k in ids])
    all_differences = []
    for _ in range(trials):
        selection = np.concatenate([positions[i] for i in rng.integers(0, len(positions), size=len(positions))])
        aa, bb = (arr[selection] for arr in ttft_arrays)
        ap, bp = aa[np.isfinite(aa)], bb[np.isfinite(bb)]
        if len(ap):
            all_differences.append((np.quantile(ap, .99) - np.quantile(bp, .99), good[selection].sum()))
    if not all_differences:
        raise RuntimeError("no jointly successful paired TTFT samples")
    limits = np.quantile(np.array(all_differences), [.025, .975], axis=0)
    return {"paired_clusters": len(clusters), "matched_requests": len(ids), "matched_successes": len(observed_a),
            "bootstrap_resamples": trials, "p99_ttft_delta_ms_95ci": limits[:, 0].tolist(),
            "goodput_req_s_delta_95ci": limits[:, 1].tolist(),
            "real_prefix_hit_rate_delta_pp": candidate["prefix_hit_rate_percent"] - baseline["prefix_hit_rate_percent"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workloads", type=Path, required=True)
    parser.add_argument("--experiment", choices=("A", "B", "all"), default="all")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    # A live run is gated by both version and hardware evidence plus the preflight in the launcher.
    if not (ROOT / "results/gpu_hardware.txt").is_file() or not (ROOT / "results/vllm_version.txt").is_file():
        raise SystemExit("live GPU hardware/version metadata required")
    with gzip.open(args.workloads, "rt", encoding="utf-8") as fh:
        data = json.load(fh)
    identity = hashlib.sha256(args.workloads.read_bytes())
    identity.update(Path(__file__).read_bytes())
    for file in ("gpu_hardware.txt", "vllm_version.txt", "gpu_model_config_sha256.txt"):
        identity.update((ROOT / "results" / file).read_bytes())
    experiment_id = identity.hexdigest()
    passed = []
    for name, concurrency_choices in (("A", (16, 32)), ("B", (32, 48))):
        if args.experiment not in (name, "all"):
            continue
        output = f"exp2{name}_routing.json"
        result = {"source": "live dual A100 vLLM counters", "experiment_id": experiment_id,
                  "bootstrap_unit": "session" if name == "A" else "arrival_block",
                  "slo": {"ttft_ms": 3000, "tpot_ms": 80}, "runs": [], "comparisons": []}
        previous_path = ROOT / "results" / output
        previous = json.loads(previous_path.read_text()) if args.resume and previous_path.is_file() else {}
        completed = {}
        if previous.get("experiment_id") == experiment_id:
            completed = {
                (row["policy"], row["hash"], row["concurrency"]): row for row in previous["runs"]
                if row["successes"] == row["requests"] == row.get("ttft_samples")
            }
            result["runs"] = list(completed.values())
        for c in concurrency_choices:
            rate = 48.0 if name == "A" else 64.0
            selected = STRATEGIES if name == "A" else STRATEGIES[:4]
            runs = {}
            for policy, mode in selected:
                result_name = f"{policy}:{mode}"
                measured = completed.get((policy, mode, c))
                print(f"{name} c={c} {result_name}{' (checkpoint)' if measured is not None else ''}", flush=True)
                if measured is None:
                    measured = launch(data[name], (policy, mode), c, rate, name)
                    result["runs"].append(measured)
                    write_json(output, result)
                    print(f"  {measured['successes']}/{measured['requests']} complete, "
                          f"APC {measured['prefix_hit_rate_percent']:.2f}%, TTFT p99 {measured['ttft_ms']['0.99']} ms, "
                          f"wall {measured['wall_s']:.1f} s", flush=True)
                runs[result_name] = measured
            optimized = runs["prefix_mesh:approx_bytes"]
            for key in ("round_robin:approx_bytes", "least_inflight:approx_bytes", "consistent_hash:approx_bytes"):
                result["comparisons"].append({"candidate": "prefix_mesh:approx_bytes", "baseline": key, "concurrency": c,
                                              **bootstrap(optimized, runs[key])})
            if name == "A":
                result["comparisons"].append({"candidate": "prefix_mesh:exact_tokens", "baseline": "prefix_mesh:approx_bytes",
                                              "concurrency": c, **bootstrap(runs["prefix_mesh:exact_tokens"], optimized)})
            write_json(output, result)
        healthy = all(row["successes"] == row["requests"] == row["ttft_samples"] for row in result["runs"])
        meaningful = all(
            item["p99_ttft_delta_ms_95ci"][1] < 0 and item["goodput_req_s_delta_95ci"][0] > 0
            for item in result["comparisons"] if item["baseline"].startswith(("round_robin:", "consistent_hash:"))
        )
        result["pass"] = healthy and (name == "A" or meaningful)
        write_json(output, result)
        passed.append(result["pass"])
    return int(not all(passed))


if __name__ == "__main__":
    raise SystemExit(main())

