import concurrent.futures
import json
import socket
import subprocess
from threading import Barrier
import time

from common import ADMIN, CHAT, GATEWAY, NODES, ROOT, batch, counter, metrics, mock_fault, payload, request, restart_gateway, write_json


def redis(*args):
    return subprocess.check_output(["redis-cli", "-p", "16379", "--raw", *args], cwd=ROOT, text=True).strip()


def hit_count():
    return sum(counter(metrics(node), "mock_attempts_total") for node in NODES)


def concurrent_requests(count, fn):
    gate = Barrier(count)
    def call(i):
        gate.wait(timeout=10)
        return fn(i)
    return batch(count, count, call)


def lua_atomicity(tag):
    source = (ROOT / "scripts/lua/reserve.lua").read_bytes()

    def test(name, rpm, tpm, debit, expected):
        gate = Barrier(200)
        key = f"prefixmesh:bench:{{{tag}-{name}}}:"

        def reserve_one(i):
            fields = [b"EVAL", source, b"2", (key + "bucket").encode(), (key + str(i)).encode(),
                      str(rpm).encode(), str(tpm).encode(), str(debit).encode()]
            command = b"*8\r\n" + b"".join(b"$%d\r\n%s\r\n" % (len(field), field) for field in fields)
            with socket.create_connection(("127.0.0.1", 16379), timeout=10) as conn:
                gate.wait(timeout=10)
                conn.sendall(command)
                with conn.makefile("rb") as inbound:
                    parts = [inbound.readline() for _ in range(3)]
            if parts[0] != b"*2\r\n" or parts[1] not in (b":0\r\n", b":1\r\n"):
                raise RuntimeError(f"unexpected Redis Lua reply {parts!r}")
            return parts[1] == b":1\r\n"

        started = time.perf_counter()
        accepted = sum(batch(200, 200, reserve_one))
        wall = time.perf_counter() - started
        return {"accepted": accepted, "rejected": 200 - accepted, "overshoot": max(0, accepted - expected),
                "wall_s": wall, "pass": accepted == expected and wall < 3}

    return {"rpm": test("rpm", 20, 1000, 8, 20),
            "tpm": test("tpm", 1000, 1000, 510, 1)}


def lua_settlement():
    reserve = str(ROOT / "scripts/lua/reserve.lua")
    settle = str(ROOT / "scripts/lua/settle.lua")
    pair = ["prefixmesh:bench:ledger", "prefixmesh:bench:receipt"]
    checks = {}
    for mode, actual, lower, upper in (("refund", 100, 899, 920), ("overage", 450, 549, 570), ("bounded_debit", 5000, -100, -100)):
        redis("DEL", *pair)
        debit = redis("--eval", reserve, *pair, ",", "20", "1000", "300").splitlines()
        settled = redis("--eval", settle, *pair, ",", "20", "1000", str(actual))
        balance = float(redis("HGET", pair[0], "t"))
        replay = redis("--eval", settle, *pair, ",", "20", "1000", str(actual))
        checks[mode] = {"admission": debit, "settlement": settled, "tpm_balance": balance, "settlement_replay": replay,
                        "pass": debit == ["1", "0"] and settled == "1" and replay == "0" and lower <= balance <= upper}
    redis("DEL", *pair)
    return checks


def stop_stream(tenant):
    conn = socket.create_connection(("127.0.0.1", 18080), timeout=5)
    upload = json.dumps(payload(prompt="settlement cancellation", max_tokens=92)).encode()
    conn.sendall((f"POST {CHAT} HTTP/1.1\r\nHost: localhost\r\nX-Tenant-ID: {tenant}\r\n"
                  f"Content-Type: application/json\r\nContent-Length: {len(upload)}\r\n\r\n").encode() + upload)
    data = b""
    while b'"content"' not in data:
        item = conn.recv(4096)
        if not item:
            raise RuntimeError("stream closed before test disconnect")
        data += item
    conn.close()


def redis_balance(tenant):
    import hashlib
    digest = hashlib.sha256(tenant.encode()).hexdigest()
    key = "prefixmesh:rl:{" + digest + "}:bucket"
    return float(redis("HGET", key, "t"))


def check_http_settlement(tag):
    fast = tag + "-http-refund"
    over = tag + "-http-overage"
    cancel = tag + "-http-cancel"
    for node in NODES:
        mock_fault(node, usage_tokens=32)
    status, _, _, _ = request(GATEWAY, "POST", CHAT, payload(max_tokens=180), {"X-Tenant-ID": fast})
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        try:
            r = redis_balance(fast)
            if r > 950: break
        except ValueError:
            pass
        time.sleep(.01)
    for node in NODES:
        mock_fault(node, usage_tokens=300)
    status2, _, _, _ = request(GATEWAY, "POST", CHAT, payload(max_tokens=8), {"X-Tenant-ID": over})
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        try:
            o = redis_balance(over)
            if o < 750: break
        except ValueError:
            pass
        time.sleep(.01)
    for node in NODES:
        mock_fault(node, usage_tokens=20, chunks=20, gap_ms=150)
    canceled_before = sum(counter(metrics(node), "mock_canceled_total") for node in NODES)
    stop_stream(cancel)
    deadline = time.monotonic() + 2
    canceled = 0
    while time.monotonic() < deadline:
        canceled = sum(counter(metrics(node), "mock_canceled_total") for node in NODES) - canceled_before
        if canceled: break
        time.sleep(.025)
    c = redis_balance(cancel)
    return {"refund_balance": r, "overage_balance": o, "disconnect_balance": c, "upstream_cancel_count": canceled,
            "pass": status == status2 == 200 and 960 <= r <= 985 and 695 <= o <= 725 and 885 <= c <= 915 and canceled == 1}


def main():
    tag = "exp3-" + str(time.time_ns())
    results = {"source": "live Redis + CPU HTTP/SSE stub", "concurrency": 200}
    try:
        restart_gateway(PREFIXMESH_RPM="20", PREFIXMESH_TPM="1000")
        for node in NODES:
            mock_fault(node)
        fallback_before = counter(metrics(ADMIN), "prefixmesh_redis_fallback_total")
        start = time.perf_counter()
        rows = concurrent_requests(200, lambda _: request(GATEWAY, "POST", CHAT, payload(max_tokens=8), {"X-Tenant-ID": tag + "-rpm"}))
        wall = time.perf_counter() - start
        codes = [r[0] for r in rows]
        rejected = [r for r in rows if r[0] == 429]
        rpm_fallback = counter(metrics(ADMIN), "prefixmesh_redis_fallback_total") - fallback_before
        results["atomic_rpm"] = {"accepted": codes.count(200), "rejected": len(rejected), "overshoot": max(0, codes.count(200) - 20),
                                 "wall_s": wall, "retry_after_count": sum("Retry-After" in r[3] for r in rejected),
                                 "redis_fallback_count": rpm_fallback, "status_counts": {code: codes.count(code) for code in set(codes)},
                                 "pass": codes.count(200) == 20 and len(rejected) == 180 and wall < 3
                                         and all("Retry-After" in r[3] for r in rejected)}
        for node in NODES:
            mock_fault(node, usage_tokens=510, delay_ms=400)
        codes = [r[0] for r in concurrent_requests(200, lambda _: request(GATEWAY, "POST", CHAT, payload(False, max_tokens=510), {"X-Tenant-ID": tag + "-tpm"}))]
        results["atomic_tpm"] = {"accepted": codes.count(200), "rejected": codes.count(429), "overshoot": max(0, codes.count(200) - 1),
                                 "pass": codes.count(200) == 1 and codes.count(429) == 199}
        results["raw_redis_atomicity"] = lua_atomicity(tag)
        for node in NODES:
            mock_fault(node)
        mixed_headers = {"X-Tenant-ID": tag + "-mixed"}
        mixed_start = time.perf_counter()
        primary = batch(12, 12, lambda _: request(GATEWAY, "POST", CHAT, payload(), mixed_headers))
        before = counter(metrics(ADMIN), "prefixmesh_redis_fallback_total")
        if redis("CLIENT", "PAUSE", "350") != "OK":
            raise RuntimeError("could not pause Redis")
        degraded = concurrent_requests(28, lambda _: request(GATEWAY, "POST", CHAT, payload(), mixed_headers))
        local_admissions = counter(metrics(ADMIN), "prefixmesh_redis_fallback_total") - before
        total = sum(row[0] == 200 for row in primary + degraded)
        results["mixed_path"] = {"redis_admissions": sum(row[0] == 200 for row in primary),
                                 "local_admissions": local_admissions, "total_admissions": total,
                                 "overshoot": max(0, total - 20),
                                 "pass": total == 20 and all(row[0] == 200 for row in primary) and local_admissions == 8
                                         and all(row[0] in (200, 429) for row in degraded) and time.perf_counter() - mixed_start < 3}
        # Let Redis resume its pending commands before checking the settlement ledger.
        if redis("PING") != "PONG":
            raise RuntimeError("Redis did not resume after pause")
        results["lua_settlement"] = lua_settlement()
        results["http_settlement"] = check_http_settlement(tag)
        restart_gateway()
        for node in NODES:
            mock_fault(node, delay_ms=650)
        sample = payload(False, tag + "-cache", max_tokens=12)
        headers = {"X-Tenant-ID": tag + "-cache", "X-Cache-Policy": "enable"}
        before = hit_count()
        with concurrent.futures.ThreadPoolExecutor(max_workers=200) as executor:
            leader = executor.submit(request, GATEWAY, "POST", CHAT, sample, headers)
            deadline = time.monotonic() + 2
            while hit_count() == before and time.monotonic() < deadline:
                time.sleep(.01)
            gate = Barrier(199)
            def cached(i):
                gate.wait(timeout=10)
                h = headers if i >= 20 else (headers | {"X-Request-Timeout-Ms": "100"})
                return request(GATEWAY, "POST", CHAT, sample, h)
            rest = list(executor.map(cached, range(199)))
            first = leader.result()
        concurrent_calls = hit_count() - before
        short = [row[2]*1000 for row in rest[:20]]
        isolated = request(GATEWAY, "POST", CHAT, sample, headers | {"X-Tenant-ID": tag + "-other"})
        cached_hit = request(GATEWAY, "POST", CHAT, sample, headers)
        results["singleflight"] = {
            "total_waiters": 200, "matching_follower_count": 199, "upstream_calls": concurrent_calls, "successful_followers": sum(r[0] == 200 for r in rest),
            "short_waiters_504": sum(r[0] == 504 for r in rest[:20]), "short_waiter_max_ms": max(short),
            "cross_tenant_added_calls": hit_count() - before - concurrent_calls,
            "pass": concurrent_calls == 1 and first[0] == isolated[0] == cached_hit[0] == 200
                    and sum(r[0] == 200 for r in rest) == 179 and all(r[0] == 504 for r in rest[:20])
                    and max(short) < 450 and hit_count() - before - concurrent_calls == 1,
        }
        owner_request = payload(False, tag + "-cache-owner-timeout", max_tokens=12)
        before = hit_count()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            owner = executor.submit(request, GATEWAY, "POST", CHAT, owner_request,
                                    headers | {"X-Request-Timeout-Ms": "180"})
            deadline = time.monotonic() + 2
            while hit_count() == before and time.monotonic() < deadline:
                time.sleep(.01)
            follower = request(GATEWAY, "POST", CHAT, owner_request, headers)
            origin = owner.result()
        owner_attempts = hit_count() - before
        results["owner_timeout"] = {"owner_http_status": origin[0], "follower_http_status": follower[0],
                                    "upstream_calls": owner_attempts,
                                    "pass": origin[0] == 504 and follower[0] == 200 and owner_attempts == 1}
        from common import stop_named
        for node in NODES:
            mock_fault(node)
        before = counter(metrics(ADMIN), "prefixmesh_redis_fallback_total")
        stop_named("redis")
        try:
            rows = concurrent_requests(24, lambda _: request(GATEWAY, "POST", CHAT, payload(), {"X-Tenant-ID": tag + "-fallback"}))
            fallback = counter(metrics(ADMIN), "prefixmesh_redis_fallback_total") - before
            results["redis_offline"] = {"success": sum(row[0] == 200 for row in rows), "fallback_count": fallback,
                                        "pass": all(row[0] == 200 for row in rows) and fallback == 24}
        finally:
            from common import run
            run("scripts/start_deps.sh")
    finally:
        write_json("exp3_ratelimit_cache.json", results)
        print(json.dumps(results, indent=2), flush=True)
        for node in NODES:
            mock_fault(node)
        restart_gateway()
    passed = [v["pass"] for v in results.values() if isinstance(v, dict) and "pass" in v]
    if (len(passed) != 7 or not all(passed) or not all(v["pass"] for v in results["lua_settlement"].values())
            or not all(v["pass"] for v in results["raw_redis_atomicity"].values())):
        raise SystemExit("Exp 3 gates failed")


if __name__ == "__main__":
    main()

