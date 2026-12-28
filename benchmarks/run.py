"""Benchmark the Docker Compose stack and write benchmarks/results.json.

    make up && make benchmark

1. Throughput: send as fast as possible with 1, 2, 4 and 8 inference workers.
2. Latency: send at a steady rate below capacity.
3. Failure: kill a worker with SIGKILL mid-run, restart it, and count losses.

Throughput is the median of several runs. The numbers describe one machine
running every component, so publish them together with the "environment" block.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parents[1]
GROUP = "inference-workers"


def compose(*args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, check=False
    )
    if check and result.returncode:
        raise SystemExit(f"docker compose {' '.join(args)} failed:\n{result.stderr}")
    return result.stdout


def wait_for_workers(count: int, timeout: float = 90) -> None:
    """Wait until the group is stable and every worker owns partitions."""
    admin = AdminClient({"bootstrap.servers": "127.0.0.1:29092"})
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        group = admin.describe_consumer_groups([GROUP])[GROUP].result()
        busy = [m for m in group.members if m.assignment and m.assignment.topic_partitions]
        if group.state.name == "STABLE" and len(busy) == len(group.members) == count:
            return
        time.sleep(0.5)
    raise SystemExit(f"Timed out waiting for {count} inference workers")


def scale(count: int) -> None:
    compose("up", "-d", "--no-recreate", "--scale", f"inference-consumer={count}", "--wait",
            "inference-consumer")  # fmt: skip
    wait_for_workers(count)


def camera(images: int, rate: float, seed: int = 0) -> dict:
    output = compose(
        "run", "--rm", "--no-deps",
        "-e", f"NUM_IMAGES={images}", "-e", f"IMAGES_PER_SECOND={rate}", "-e", f"SEED={seed}",
        "camera", check=False,
    )  # fmt: skip
    lines = output.strip().splitlines()
    if not lines or not lines[-1].startswith("{"):
        raise SystemExit("The camera did not report a summary")
    return json.loads(lines[-1])


def kill_and_restart(delay: float, downtime: float, events: dict) -> None:
    time.sleep(delay)
    victim = compose("ps", "-q", "inference-consumer").split()[0]
    subprocess.run(["docker", "kill", victim], check=True, capture_output=True)
    events["killed"] = victim[:12]
    time.sleep(downtime)
    subprocess.run(["docker", "start", victim], check=True, capture_output=True)


def restart_counts() -> dict[str, int]:
    ids = compose("ps", "-aq", "inference-consumer").split()
    output = subprocess.run(
        ["docker", "inspect", "--format", "{{.Id}} {{.RestartCount}}", *ids],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    return {line.split()[0][:12]: int(line.split()[1]) for line in output.splitlines()}


def environment() -> dict:
    info = json.loads(
        subprocess.run(
            ["docker", "info", "--format", "{{json .}}"], capture_output=True, text=True, check=True
        ).stdout
    )
    return {
        "date": datetime.now(UTC).date().isoformat(),
        "host": f"{platform.system()} {platform.machine()}, {os.cpu_count()} cores",
        "docker_cpus": info["NCPU"],
        "docker_memory_gib": round(info["MemTotal"] / 2**30, 1),
        "ml_server_replicas": 1,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--images", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--steady-rate", type=float, default=50)
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks" / "results.json")
    args = parser.parse_args()
    report: dict = {"environment": environment(), "throughput": []}

    for count in args.workers:
        scale(count)
        camera(200, 0)  # warm up connections and caches
        runs = [camera(args.images, 0, seed) for seed in range(args.repeats)]
        rates = [run["throughput_images_per_second"] for run in runs]
        row = {
            "workers": count,
            "images_per_run": args.images,
            "median_images_per_second": statistics.median(rates),
            "all_runs": rates,
            "missing": sum(run["missing_results"] for run in runs),
            "duplicates": sum(run["duplicate_results"] for run in runs),
        }
        report["throughput"].append(row)
        print(json.dumps(row), flush=True)

    scale(4)
    report["steady_load"] = {"workers": 4, "rate": args.steady_rate} | camera(
        int(args.steady_rate * 20), args.steady_rate
    )
    print(json.dumps(report["steady_load"]), flush=True)

    events: dict = {}
    before = restart_counts()
    killer = threading.Thread(target=kill_and_restart, args=(8, 5, events))
    killer.start()
    summary = camera(int(args.steady_rate * 25), args.steady_rate)
    killer.join()
    if "killed" not in events:
        raise SystemExit("No worker was killed, so the failure test is not valid")
    after = restart_counts()
    collateral = sum(after[i] > before.get(i, 0) for i in after if i != events["killed"])
    report["worker_failure"] = {
        "other_workers_that_crashed": collateral,
        "workers": 4,
        "rate": args.steady_rate,
        "fault": "SIGKILL one worker about 8 s in, restart it 5 s later",
    } | summary
    print(json.dumps(report["worker_failure"]), flush=True)
    wait_for_workers(4)

    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
