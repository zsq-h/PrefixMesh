import argparse
import concurrent.futures
import json
import os
import signal
import subprocess
import time
import traceback

from common import ADMIN, CHAT, GATEWAY, NODES, ROOT, TOOL, counter, metrics, payload, psql, request, run, sample_stream, write_json


def wait_for(fn, timeout, message):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(.15)
    raise RuntimeError(message)


def kill_managed(name):
    verification = subprocess.check_output(
        ["bash", "-c", 'source scripts/process.sh; managed_alive "$1" && cat ".runtime/$1.pid"', "_", name],
        cwd=ROOT, text=True,
    )
    pid = int(verification.split()[0])
    if name.startswith("gpu-") and os.getpgid(pid) == pid:
        os.killpg(pid, signal.SIGKILL)
    else:
        os.kill(pid, signal.SIGKILL)
    return pid


def worker_recovery(gpu):
    tenant = f"chaos-{'gpu' if gpu else 'cpu'}-{time.time_ns()}"
    payloads = [
        {"model": "Qwen2.5-7B-Instruct", "max_turns": 4, "max_tokens": 512,
         "messages": [{"role": "system", "content": (
             "Run exactly one tool per turn, using this order: doc_lookup, sql_readonly_query, policy_check. "
             "After the third tool response, give a final answer without calling any tool again. Use strict JSON arguments."
         )}, {"role": "user", "content": (
             f"Ticket {i}. Look up PrefixMesh with topic prefixmesh; "
             "then read order ID A100 from dataset orders; then check the policy for operation read."
         )}]} for i in range(20)
    ]

    if gpu:
        for item in payloads:
            item["tool_sequence"] = ["doc_lookup", "sql_readonly_query", "policy_check"]

    def submit(i):
        code, raw, _, _ = request(GATEWAY, "POST", "/v1/agent/runs", payloads[i % 20],
                                  {"X-Tenant-ID": tenant, "Idempotency-Key": f"{tenant}-{i % 20}"})
        if code != 202:
            raise RuntimeError(f"agent submission HTTP {code}: {raw[:500]}")
        return json.loads(raw)["run_id"]

    status, _, _, _ = request(TOOL, "POST", "/admin/fault", {"after_commit_ms": 12000})
    if status != 204:
        raise RuntimeError(f"tool fault setup HTTP {status}")
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=40) as executor:
            ids = list(executor.map(submit, range(40)))
        conflict = request(GATEWAY, "POST", "/v1/agent/runs", payloads[1],
                           {"X-Tenant-ID": tenant, "Idempotency-Key": f"{tenant}-0"})[0]
        isolation = request(GATEWAY, "GET", "/v1/agent/runs/" + ids[0],
                            headers={"X-Tenant-ID": tenant + "-other"})[0]
        active_query = (
            "SELECT count(*) FROM tool_audit t JOIN agent_runs r ON split_part(t.call_id,':',1)=r.run_id::text "
            f"WHERE r.tenant_id='{tenant}' AND NOT EXISTS (SELECT 1 FROM agent_steps s WHERE s.tool_call_id=t.call_id)"
        )
        committed_at_kill = wait_for(lambda: int(psql(active_query)), 90, "no tool effect entered post-commit fault window")
        worker_pid = kill_managed("agent-worker")
        killed_at = time.monotonic()
    finally:
        request(TOOL, "POST", "/admin/fault", {})
    run("scripts/start_gpu_services.sh" if gpu else "scripts/start_cpu.sh")

    def done():
        raw = psql(f"SELECT status,count(*) FROM agent_runs WHERE tenant_id='{tenant}' GROUP BY status")
        states = {name: int(value) for name, value in (row.split("|") for row in raw.splitlines())}
        return states if states.get("SUCCEEDED", 0) + states.get("FAILED", 0) == 20 else None

    counts = wait_for(done, 600 if gpu else 45, "worker recovery deadline exceeded")
    recovered_after = time.monotonic() - killed_at
    db_rows = psql(f"SELECT count(*),count(DISTINCT idempotency_key),min(completed_turns),max(completed_turns) FROM agent_runs WHERE tenant_id='{tenant}'")
    db_count, keys, min_turns, max_turns = (int(value) for value in db_rows.split("|"))
    audit = psql(
        "SELECT count(*),count(DISTINCT t.call_id),coalesce(sum(t.request_count-1),0), "
        "(SELECT count(*) FROM agent_steps s JOIN agent_runs a USING (run_id) "
        f"WHERE a.tenant_id='{tenant}' AND s.step_type='tool') "
        "FROM tool_audit t JOIN agent_runs r ON split_part(t.call_id,':',1)=r.run_id::text "
        f"WHERE r.tenant_id='{tenant}'"
    )
    executed, distinct, replayed, finished_steps = (int(value) for value in audit.split("|"))
    tool_log = (ROOT / ".runtime/tool-server.log").read_text(encoding="utf-8", errors="replace")
    matching_log = [line for line in tool_log.splitlines() if 'tool executed' in line and any("call_id=" + uid + ":" in line for uid in set(ids))]
    tool_ids = {line.split("call_id=", 1)[1].split()[0] for line in matching_log}
    expected_tools = 60
    result = {
        "tenant": tenant, "killed_worker_pid": worker_pid, "unique_run_ids": len(set(ids)),
        "same_run_for_every_replay": ids[:20] == ids[20:], "conflicting_payload_http_status": conflict,
        "cross_tenant_query_http_status": isolation, "database_rows": db_count, "database_unique_keys": keys,
        "statuses": counts, "min_llm_turns": min_turns, "max_llm_turns": max_turns,
        "tool_effects_committed_before_kill": committed_at_kill, "tool_effects_audit_rows": executed,
        "distinct_tool_effects": distinct, "tool_step_rows": finished_steps,
        "tool_http_replays_served_from_audit": replayed, "audited_tool_log_lines": len(matching_log),
        "duplicate_tool_effects": len(matching_log) - len(tool_ids), "recovery_elapsed_s": recovered_after,
    }
    result["pass"] = (
        ids[:20] == ids[20:] and len(set(ids)) == db_count == keys == counts.get("SUCCEEDED") == 20
        and conflict == 409 and isolation == 404 and min_turns == max_turns == 4
        and executed == distinct == finished_steps == len(matching_log) == len(tool_ids) == expected_tools
        and replayed >= 1
    )
    if gpu:
        result["tool_sequence"] = payloads[0]["tool_sequence"]
    return result


def dlq_cpu(tenant):
    body = {"model": "Qwen2.5-7B-Instruct", "max_turns": 1,
            "messages": [{"role": "user", "content": "exercise terminal path"}]}
    status, raw, _, _ = request(GATEWAY, "POST", "/v1/agent/runs", body,
                                {"X-Tenant-ID": tenant, "Idempotency-Key": tenant + "-dlq"})
    if status != 202:
        raise RuntimeError(f"dead-letter test submission HTTP {status}")
    uid = json.loads(raw)["run_id"]

    def dlq():
        if psql(f"SELECT status FROM agent_runs WHERE run_id='{uid}'") != "FAILED":
            return None
        lines = subprocess.check_output(
            ["redis-cli", "-p", "16379", "--raw", "XRANGE", "prefixmesh:agent:dlq", "-", "+"], text=True,
        ).splitlines()
        count = lines.count(uid)
        return count or None

    entered = wait_for(dlq, 15, "terminal agent run did not reach DLQ")
    return {"failed_run_id": uid, "dead_letter_entries": entered, "pass": entered == 1}


def breaker_state(node):
    return int(metrics(ADMIN)[f'prefixmesh_breaker_state{{node="{node}"}}'])


def gpu_fault(mode):
    node = NODES[1]
    setup = "scripts/restart_gpu1.sh"
    if mode == "crash":
        kill_managed("gpu-1")
    else:
        kill_managed("gpu-1")
        run(setup, {"PREFIXMESH_GPU1_PORT": "18103"})
        run("scripts/start_gray.sh")
    try:
        before = counter(metrics(ADMIN), "prefixmesh_failovers_total")
        start = time.monotonic()
        samples = []
        while breaker_state(node) != 1 and len(samples) < 12:
            row = sample_stream(GATEWAY, payload(max_tokens=16), {
                "X-Router-Policy": "round_robin", "X-TTFT-Timeout-Ms": "3000",
            }, timeout=45)
            samples.append(row)
        elapsed = time.monotonic() - start
        opened = breaker_state(node) == 1
        retries = counter(metrics(ADMIN), "prefixmesh_failovers_total") - before
        after = [sample_stream(GATEWAY, payload(max_tokens=16), {"X-Router-Policy": "round_robin"}) for _ in range(10)]
    finally:
        if mode == "gray":
            from common import stop_named
            stop_named("gray-1")
            stop_named("gpu-1")
        run(setup)
    wait_for(lambda: breaker_state(node) == 2, 30, "restarted vLLM did not become half-open")
    probes = [sample_stream(GATEWAY, payload(max_tokens=16), {"X-Router-Policy": "round_robin"}) for _ in range(8)]
    closed = breaker_state(node) == 0
    after_ok = sum(row.get("done", False) for row in after)
    return {"opened": opened, "ejection_elapsed_s": elapsed, "transparent_failover_attempts": retries,
            "successful_initial_requests": sum(row.get("done", False) for row in samples),
            "initial_requests": samples, "post_ejection_requests": after, "recovery_requests": probes,
            "post_ejection_error_rate": 1 - after_ok / len(after), "half_open_observed": True,
            "recovered_closed": closed, "pass": opened and retries > 0 and after_ok == len(after) and closed
                and all(row.get("done", False) for row in samples)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("cpu", "gpu"), required=True)
    parser.add_argument("--case", choices=("crash", "gray", "worker", "all"), default="all")
    args = parser.parse_args()
    gpu = args.mode == "gpu"
    result = {"source": "live vLLM + live PostgreSQL/Redis" if gpu else "CPU stub + live PostgreSQL/Redis"}
    if args.case != "all":
        if not gpu:
            parser.error("--case is available for the GPU run")
        path = ROOT / "results/exp4_gpu_chaos.json"
        if path.exists():
            result = json.loads(path.read_text(encoding="utf-8"))

    def run_case(name, operation):
        try:
            result[name] = operation()
        except Exception as error:
            traceback.print_exc()
            result[name] = {"pass": False, "error": str(error)}
        write_json("exp4_gpu_chaos.json", result)

    try:
        if gpu:
            for name in ("crash", "gray"):
                if args.case in (name, "all"):
                    run_case(name, lambda: gpu_fault(name))
            if args.case in ("worker", "all"):
                run_case("worker", lambda: worker_recovery(True))
        else:
            result["worker"] = worker_recovery(False)
            result["dlq"] = dlq_cpu(result["worker"]["tenant"] + "-terminal")
    finally:
        write_json("exp4_gpu_chaos.json" if gpu else "cpu_worker_rehearsal.json", result)
        print(json.dumps(result, indent=2), flush=True)
    if any(not value["pass"] for value in result.values() if isinstance(value, dict)):
        raise SystemExit("chaos gates failed")


if __name__ == "__main__":
    main()

