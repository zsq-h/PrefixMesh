import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
GATEWAY = "http://127.0.0.1:18080"
ADMIN = "http://127.0.0.1:18081"
TOOL = "http://127.0.0.1:18200"
NODES = ["http://127.0.0.1:18101", "http://127.0.0.1:18102"]
CHAT = "/v1/chat/completions"


def write_json(name, value):
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / name
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def quantile(values, q):
    if not values:
        return None
    values = sorted(values)
    p = (len(values) - 1) * q
    lower = int(p)
    upper = min(lower + 1, len(values) - 1)
    return values[lower] + (values[upper] - values[lower]) * (p - lower)


def batch(count, workers, fn):
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        return list(executor.map(fn, range(count)))


def request(base, method, path, payload=None, headers=None, timeout=45):
    address = urlsplit(base)
    conn = http.client.HTTPConnection(address.hostname, address.port, timeout=timeout)
    fields = {"Content-Type": "application/json", **(headers or {})}
    start = time.perf_counter()
    try:
        body = None if payload is None else json.dumps(payload, ensure_ascii=False).encode()
        conn.request(method, path, body, fields)
        response = conn.getresponse()
        return response.status, response.read(), time.perf_counter() - start, dict(response.getheaders())
    finally:
        conn.close()


def sample_stream(base, payload, headers=None, timeout=200):
    address = urlsplit(base)
    conn = http.client.HTTPConnection(address.hostname, address.port, timeout=timeout)
    fields = {"Content-Type": "application/json", **(headers or {})}
    start = time.perf_counter()
    deltas, total, status = [], 0, 0
    complete = False
    timing = None
    try:
        conn.request("POST", CHAT, json.dumps(payload, ensure_ascii=False).encode(), fields)
        response = conn.getresponse()
        status = response.status
        header = response.getheader("Server-Timing")
        if header and "dur=" in header:
            timing = float(header.split("dur=", 1)[1])
        if status != 200:
            error = response.read(2048).decode("utf-8", errors="replace")
            return {"status": status, "done": False, "error": error,
                    "elapsed_s": time.perf_counter() - start}
        else:
            pending = None
            while line := response.readline():
                if line.startswith(b"data:"):
                    pending = line[5:].strip()
                elif not line.strip() and pending:
                    at = time.perf_counter() - start
                    if pending == b"[DONE]":
                        complete = True
                        break
                    packet = json.loads(pending)
                    usage = packet.get("usage")
                    if usage:
                        total = usage.get("completion_tokens", 0)
                    for choice in packet.get("choices", []):
                        value = choice.get("delta", {})
                        if any(value.get(key) for key in ("content", "reasoning", "reasoning_content", "tool_calls")):
                            deltas.append(at)
                            break
                    pending = None
    except (OSError, http.client.HTTPException, ValueError) as error:
        return {"status": status, "done": False, "error": str(error), "elapsed_s": time.perf_counter() - start}
    finally:
        conn.close()
    return {
        "status": status, "done": complete, "elapsed_s": time.perf_counter() - start,
        "ingress_ms": timing, "ttft_s": deltas[0] if deltas else None,
        "itl_s": [b - a for a, b in zip(deltas, deltas[1:])],
        "tpot_s": (deltas[-1] - deltas[0]) / (total - 1) if len(deltas) > 1 and total > 1 else None,
        "tokens": total,
    }


def metrics(base):
    status, body, _, _ = request(base, "GET", "/metrics")
    if status != 200:
        raise RuntimeError(f"{base} metrics HTTP {status}")
    out = {}
    for line in body.decode().splitlines():
        if not line or line.startswith("#"):
            continue
        try:
            if "}" in line:
                end = line.rindex("}")
                key = line[:end + 1]
                value = line[end + 1:].split()[0]
            else:
                key, value, *_ = line.split()
            out[key] = float(value)
        except (ValueError, IndexError):
            continue
    return out


def counter(lines, name):
    return sum(value for key, value in lines.items() if key == name or key.startswith(name + "{"))


def mock_fault(base, **settings):
    status, _, _, _ = request(base, "POST", "/admin/fault", settings)
    if status != 204:
        raise RuntimeError(f"{base} fault endpoint HTTP {status}")


def psql(query):
    return subprocess.check_output(
        ["psql", "-XAt", "-F", "|", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
         "-p", "15432", "-U", "prefixmesh", "-d", "prefixmesh", "-c", query],
        text=True, cwd=ROOT,
    ).strip()


def run(script, env=None):
    subprocess.run(["bash", str(ROOT / script)], cwd=ROOT, env=None if env is None else (os.environ | env), check=True)


def stop_named(name):
    subprocess.run(["bash", "-c", 'source scripts/process.sh; managed_stop "$1"', "_", name],
                   cwd=ROOT, check=True)


def restart_gateway(**env):
    stop_named("gateway")
    run("scripts/start_cpu.sh", env)


def payload(stream=True, prompt="PrefixMesh benchmark prompt", max_tokens=8):
    return {"model": "Qwen2.5-7B-Instruct", "temperature": 0, "stream": stream,
            "max_tokens": max_tokens, "messages": [{"role": "user", "content": prompt}]}

