import json
import time

from bench_chaos import breaker_state, kill_managed, wait_for
from common import ADMIN, GATEWAY, NODES, counter, metrics, mock_fault, payload, run, sample_stream, write_json


def shoot(mode):
    node = NODES[1]
    if mode == "crash":
        kill_managed("mock-1")
    else:
        mock_fault(node, delay_ms=4000)
    settings = {"X-Router-Policy": "round_robin", "X-TTFT-Timeout-Ms": "3000"}
    calls = []
    before = counter(metrics(ADMIN), "prefixmesh_failovers_total")
    start = time.monotonic()
    try:
        for _ in range(12):
            if breaker_state(node) == 1:
                break
            calls.append(sample_stream(GATEWAY, payload(), settings, timeout=8))
        elapsed = time.monotonic() - start
        opened = breaker_state(node) == 1
        during = [sample_stream(GATEWAY, payload(), settings, timeout=8) for _ in range(10)]
        retries = counter(metrics(ADMIN), "prefixmesh_failovers_total") - before
    finally:
        if mode == "crash":
            run("scripts/start_cpu.sh")
        else:
            mock_fault(node)
    wait_for(lambda: breaker_state(node) == 2, 15, "mock upstream did not enter half-open")
    probes = [sample_stream(GATEWAY, payload(), settings, timeout=8) for _ in range(8)]
    closed = breaker_state(node) == 0
    good = sum(row.get("done", False) for row in during)
    return {
        "opened": opened, "ejection_elapsed_s": elapsed, "failovers": retries,
        "post_ejection_error_rate": 1 - good / len(during), "half_open_observed": True,
        "recovered_closed": closed, "initial_samples": calls, "post_ejection_samples": during,
        "probe_samples": probes, "pass": opened and retries == 3 and good == len(during) and closed
            and all(row.get("done", False) for row in calls + probes),
    }


if __name__ == "__main__":
    result = {"source": "CPU HTTP/SSE stub"}
    try:
        for mode in ("crash", "gray"):
            result[mode] = shoot(mode)
    finally:
        write_json("cpu_upstream_chaos.json", result)
        print(json.dumps({s: {k: v for k, v in row.items() if not k.endswith("_samples")}
                          for s, row in result.items() if isinstance(row, dict)}, indent=2))
    if not all(result[case]["pass"] for case in ("crash", "gray")):
        raise SystemExit("stub fault rehearsal failed")

