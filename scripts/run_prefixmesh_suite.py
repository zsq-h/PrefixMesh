import argparse
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
TIMEZONE = "Asia/Shanghai"


def capture(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def output(*args):
    try:
        return subprocess.check_output(args, cwd=ROOT, stderr=subprocess.DEVNULL, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def save(name, data):
    (RESULTS / name).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def environment():
    release = dict(line.split("=", 1) for line in capture("/etc/os-release").splitlines() if "=" in line)
    cores = capture("/sys/fs/cgroup/cpu.max").split()
    cap = capture("/sys/fs/cgroup/memory.max")
    model = next((line.split(":", 1)[1].strip() for line in capture("/proc/cpuinfo").splitlines() if line.startswith("model name")), platform.machine())
    save("cpu_environment.json", {
        "time_local": datetime.now(ZoneInfo(TIMEZONE)).isoformat(timespec="seconds"),
        "timezone": TIMEZONE, "os": release.get("PRETTY_NAME", platform.platform()).strip('"'),
        "cpu_model": model, "cpu_quota_cores": int(cores[0]) / int(cores[1]) if cores and cores[0] != "max" else len(os.sched_getaffinity(0)),
        "memory_limit_gib": int(cap) / 2**30 if cap.isdigit() else os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30,
        "data_disk_gib": shutil.disk_usage(ROOT).total / 2**30,
        "go": output("bash", "-c", "source scripts/env.sh && go version"),
        "postgresql": output("pg_config", "--version"), "redis": output("redis-server", "--version"),
        "gpu_count": sum(line.startswith("GPU ") for line in output("nvidia-smi", "-L").splitlines()),
    })


def task(command, log=None):
    print("+", *command, flush=True)
    if log:
        with (RESULTS / log).open("w", encoding="utf-8") as out:
            code = subprocess.call(command, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)
        print(f"  {log} exit={code}", flush=True)
        return code
    return subprocess.call(command, cwd=ROOT)


def go(*args, log):
    return task(["bash", "-c", 'source scripts/env.sh && go "$@"', "_", *args], log)


def phase_cpu():
    environment()
    status = {}
    try:
        status["vet"] = go("vet", "./...", log="go_vet.txt")
        status["race"] = go("test", "-race", "-count=1", "-v", "./...", log="go_test_race.txt")
        status["workloads"] = task([sys.executable, "bench/build_workloads.py", "--output", ".runtime/workloads_cpu.json.gz",
                                    "--manifest", "results/cpu_workloads_manifest.json"], "cpu_workloads.txt")
        if task(["bash", "scripts/build.sh"], "cpu_build.txt") or task(["bash", "scripts/start_deps.sh"], "cpu_start_deps.txt"):
            status["startup"] = 1
            return status
        # Restart the Go services so all checks exercise the binaries from this run.
        for name in ("agent-worker", "gateway", "tool-server", "mock-0", "mock-1"):
            code = task(["bash", "-c", 'source scripts/process.sh && managed_stop "$1"', "_", name])
            if code:
                status["startup"] = code
                return status
        status["startup"] = task(["bash", "scripts/start_cpu.sh"], "cpu_start_services.txt")
        if status["startup"] != 0:
            return status
        status["exp3"] = task([sys.executable, "bench/bench_ratelimit_cache.py"], "exp3_ratelimit_cache.txt")
        status["worker"] = task([sys.executable, "bench/bench_chaos.py", "--mode", "cpu"], "cpu_worker_rehearsal.txt")
        status["stub_chaos"] = task([sys.executable, "bench/bench_stub_chaos.py"], "cpu_upstream_chaos.txt")
        status["exp1"] = task(["bash", "bench/bench_pprof.sh"], "exp1_run.txt")
        if status["exp1"] == 0:
            data = json.loads((RESULTS / "exp1_sse.json").read_text(encoding="utf-8"))
            latency = data["paths"]["v1_optimized"]["summary"]["ingress_p99_ms"]
            status["latency_gate"] = int(latency is None or latency >= 2)
    finally:
        status["cleanup"] = task(["bash", "scripts/stop_all.sh"], "cpu_cleanup.txt")
        save("cpu_suite_status.json", status)
    return status


def phase_gpu():
    status = {}
    model = Path(os.environ.get("PREFIXMESH_MODEL_DIR", ROOT / ".runtime/model"))
    venv = Path(os.environ.get("PREFIXMESH_GPU_ENV", ROOT / ".runtime/gpu-venv"))
    try:
        for name, script in (("setup", "setup_gpu.sh"), ("build", "build.sh"), ("dependencies", "start_deps.sh"),
                             ("replicas", "start_dual_vllm.sh"), ("gateway", "start_gpu_services.sh")):
            status[name] = task(["bash", f"scripts/{script}"], f"gpu_{name}.txt")
            if status[name] != 0:
                return status
        status["workloads"] = task([str(venv / "bin/python"), "bench/build_workloads.py", "--tokenizer", str(model / "tokenizer.json"),
                                    "--output", ".runtime/workloads_gpu.json.gz", "--manifest", "results/gpu_workloads_manifest.json"],
                                   "gpu_workloads.txt")
        if status["workloads"] == 0:
            routing = [str(venv / "bin/python"), "bench/bench_routing.py",
                       "--workloads", ".runtime/workloads_gpu.json.gz"]
            if os.environ.get("PREFIXMESH_RESUME_ROUTING") == "1":
                routing.append("--resume")
            status["routing"] = task(routing, "gpu_routing.txt")
        # Reinitialize the gateway to the default policy and hash before fault injection.
        task(["bash", "-c", "source scripts/process.sh && managed_stop gateway"])
        if task(["bash", "scripts/start_gpu_services.sh"]) == 0:
            status["chaos"] = task([sys.executable, "bench/bench_chaos.py", "--mode", "gpu"], "gpu_chaos.txt")
        else:
            status["chaos"] = 1
    finally:
        status["cleanup"] = task(["bash", "scripts/stop_all.sh"], "gpu_cleanup.txt")
        save("gpu_suite_status.json", status)
    return status


def phase_gpu_routing():
    status = {}
    model = Path(os.environ.get("PREFIXMESH_MODEL_DIR", ROOT / ".runtime/model"))
    venv = Path(os.environ.get("PREFIXMESH_GPU_ENV", ROOT / ".runtime/gpu-venv"))
    workloads = ".runtime/workloads_gpu.json.gz"
    try:
        status["baseline"] = task(
            ["nvidia-smi", "--query-gpu=index,memory.used", "--format=csv,noheader,nounits"],
            "gpu_memory_baseline.csv",
        )
        if status["baseline"]:
            return status
        steps = (
            ("workloads", [str(venv / "bin/python"), "bench/build_workloads.py",
                           "--tokenizer", str(model / "tokenizer.json"), "--output", workloads,
                           "--manifest", "results/gpu_workloads_manifest.json"], "gpu_workloads.txt"),
            ("race", ["bash", "-c", "source scripts/env.sh && go test -race ./..."], "gpu_routing_race.txt"),
            ("dependencies", ["bash", "scripts/start_deps.sh"], "gpu_routing_dependencies.txt"),
            ("replicas", ["bash", "scripts/start_dual_vllm.sh"], "gpu_routing_replicas.txt"),
            ("routing", [str(venv / "bin/python"), "bench/bench_routing.py",
                         "--workloads", workloads, "--resume"], "gpu_routing.txt"),
        )
        for name, command, log in steps:
            status[name] = task(command, log)
            if status[name]:
                break
    finally:
        status["cleanup"] = task(["bash", "scripts/stop_all.sh"], "gpu_cleanup.txt")
        save("gpu_routing_rerun_status.json", status)
    return status


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=("cpu", "gpu", "gpu-routing", "all"), required=True)
    choice = parser.parse_args().phase
    RESULTS.mkdir(exist_ok=True)
    (ROOT / ".runtime").mkdir(exist_ok=True)
    with (ROOT / ".runtime/suite.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("a PrefixMesh suite is already running")
        return run_phases(choice)


def run_phases(choice):
    checks = {}
    if choice in ("cpu", "all"):
        checks.update(phase_cpu())
    if choice in ("gpu", "all"):
        checks.update({"gpu_" + key: value for key, value in phase_gpu().items()})
    if choice == "gpu-routing":
        checks.update(phase_gpu_routing())
    report = task([sys.executable, "bench/generate_report.py"])
    print(json.dumps(checks, indent=2), flush=True)
    return report or int(any(checks.values()))


if __name__ == "__main__":
    raise SystemExit(main())

