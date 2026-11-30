import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import subprocess
import time

from common import ADMIN, GATEWAY, NODES, RESULTS, ROOT, batch, metrics, mock_fault, payload, quantile, request, restart_gateway, sample_stream, write_json


def summarize(rows, wall):
    successes = [entry for entry in rows if entry.get("done")]
    ingress = [row["ingress_ms"] for row in successes if row["ingress_ms"] is not None]
    return {
        "requests": len(rows), "completed": len(successes), "wall_s": wall,
        "rps": len(successes) / wall,
        "ttft_p50_ms": quantile([x["ttft_s"] * 1000 for x in successes if x["ttft_s"] is not None], .5),
        "ttft_p99_ms": quantile([x["ttft_s"] * 1000 for x in successes if x["ttft_s"] is not None], .99),
        "ingress_p50_ms": quantile(ingress, .5), "ingress_p99_ms": quantile(ingress, .99),
    }


def gc_delta(before, after):
    buckets = []
    prev = 0
    for key, value in after.items():
        found = re.fullmatch(r'prefixmesh_gc_pause_seconds_bucket\{le="([^"]+)"\}', key)
        if found:
            buckets.append((float(found[1]), int(value - before.get(key, 0))))
    buckets.sort()
    out = {}
    for upper, accumulated in buckets:
        if accumulated > prev:
            out[str(upper)] = accumulated - prev
        prev = accumulated
    p99 = next((upper * 1000 for upper, n in buckets if prev and n >= .99 * prev), None)
    return {"count": prev, "p99_upper_bound_ms": p99, "nonempty_buckets_s": out}


def measure(base, count, workers):
    body = payload(prompt="Shared system benchmark prefix " * 16)
    env = os.environ | {"GOMAXPROCS": os.environ.get("PREFIXMESH_LOAD_CPUS", "4")}
    output = subprocess.check_output(
        [str(ROOT / ".runtime/sse-load"), "-base", base, "-body", json.dumps(body),
         "-requests", str(count), "-concurrency", str(workers), "-warmup", str(min(64, count))],
        cwd=ROOT, env=env,
    )
    trial = json.loads(output)
    rows, wall = trial["rows"], trial["wall_s"]
    return summarize(rows, wall), rows


def profile(path, workers):
    def save(name, endpoint):
        code, content, _, _ = request(ADMIN, "GET", endpoint, timeout=15)
        if code != 200 or not content.startswith(b"\x1f\x8b"):
            raise RuntimeError(f"invalid HTTP runtime profile: {name} HTTP {code}")
        (RESULTS / f"{path}.http.{name}.pb.gz").write_bytes(content)

    restart_gateway(PREFIXMESH_PATH=path, PREFIXMESH_PROFILE_MUTEX="1")
    with ThreadPoolExecutor(max_workers=1) as pool:
        cpu = pool.submit(save, "cpu", "/debug/pprof/profile?seconds=2")
        body = payload(prompt="Shared runtime profile prefix " * 16)
        while not cpu.done():
            batch(256, workers, lambda _: sample_stream(GATEWAY, body, timeout=10))
        cpu.result()
    save("heap", "/debug/pprof/heap")
    save("mutex", "/debug/pprof/mutex")


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--requests", type=int, default=1200)
    args.add_argument("--concurrency", type=int, default=64)
    params = args.parse_args()
    for node in NODES:
        mock_fault(node, chunks=24)
    results = {"source": "CPU SSE stub", "load_client": "Go HTTP/1.1 persistent connections",
               "concurrency": params.concurrency, "paths": {}}
    try:
        labels = ["direct", "v0_naive", "v1_optimized"]
        for label in labels:
            if label == "direct":
                base = NODES[0]
                before = {}
            else:
                restart_gateway(PREFIXMESH_PATH=label, GODEBUG="gctrace=0")
                base = GATEWAY
                before = metrics(ADMIN)
            summary, rows = measure(base, params.requests, params.concurrency)
            if before:
                summary["gc_stw"] = gc_delta(before, metrics(ADMIN))
            results["paths"][label] = {"summary": summary, "requests": rows}
        write_json("exp1_sse.json", results)
        for label, item in results["paths"].items():
            print(label, item["summary"], flush=True)
        if any(row["summary"]["completed"] != params.requests for row in results["paths"].values()):
            raise SystemExit("SSE stream requests failed")
        for label in labels[1:]:
            profile(label, params.concurrency)
    finally:
        for node in NODES:
            mock_fault(node)
        restart_gateway(PREFIXMESH_PATH="v1_optimized")


if __name__ == "__main__":
    main()

