"""Monitor bounded ML checks/training/reload while preserving raw and Gold hashes."""

import json
import subprocess
import time
from uuid import uuid4

from app.config import ROOT
from scripts.run_integration import ABORT_MINIMUM, host_available, memory_gate
from scripts.verify_gold import GOLD_SUMMARY, RAW_SUMMARY, query

COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "docker-compose.ml.yml",
    "--profile",
    "ml",
]


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)


def run(label, arguments, directory):
    gate = memory_gate(full=False)
    save(directory / f"{label}-gate.json", gate)
    if not gate["allowed"]:
        raise RuntimeError("ML NOT RUN: existing fixture memory gate failed")
    name = f"telco-ml-{label}-{uuid4().hex[:8]}"
    args = (
        COMPOSE
        + ["run", "--no-deps", "--name", name, "-e", "TELCO_TEST_POSTGRES=1", "ml"]
        + arguments
    )
    result = {"container": name, "command": args, "gate": gate, "samples": []}
    start = time.monotonic()
    with (directory / f"{label}.log").open("x", encoding="utf-8") as log:
        process = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        try:
            while process.poll() is None:
                free = host_available()
                stats = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}", name],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                health = subprocess.run(
                    COMPOSE + ["ps", "--format", "json", "postgres"],
                    cwd=ROOT,
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=True,
                )
                result["samples"].append(
                    {
                        "seconds": round(time.monotonic() - start, 2),
                        "host_available_bytes": free,
                        "docker_stats": stats.stdout.strip(),
                        "postgres": health.stdout.strip(),
                    }
                )
                if (
                    free < ABORT_MINIMUM
                    or json.loads(health.stdout).get("Health") != "healthy"
                ):
                    raise RuntimeError(
                        "ML aborted: low host RAM or unhealthy PostgreSQL"
                    )
                time.sleep(1)
            if process.returncode:
                raise RuntimeError(f"ML {label} failed; see retained log")
        finally:
            if process.poll() is None:
                subprocess.run(
                    ["docker", "stop", "-t", "5", name],
                    capture_output=True,
                    timeout=20,
                    check=True,
                )
            result["exit_code"] = process.wait(timeout=30)
            result["elapsed_seconds"] = round(time.monotonic() - start, 2)
            state = subprocess.run(
                [
                    "docker",
                    "inspect",
                    name,
                    "--format",
                    "exit={{.State.ExitCode}} OOM={{.State.OOMKilled}} "
                    "pids={{.HostConfig.PidsLimit}} memory={{.HostConfig.Memory}}",
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            result["state"] = state.stdout.strip()
            save(directory / f"{label}-metrics.json", result)
    print(f"{label}: PASS", flush=True)


def main():
    directory = ROOT / "runtime" / f"ml-{uuid4().hex}"
    directory.mkdir(parents=True)
    print(f"Evidence: {directory}", flush=True)
    gate = memory_gate(full=False)
    save(directory / "initial-gate.json", gate)
    if not gate["allowed"]:
        raise SystemExit("ML NOT RUN: existing fixture memory gate failed")
    before = {"raw": query(RAW_SUMMARY), "gold": query(GOLD_SUMMARY)}
    save(directory / "database-before.json", before)
    if before["gold"]["rows"] > 5000:
        full = memory_gate(full=True)
        save(directory / "large-gold-gate.json", full)
        if not full["allowed"]:
            raise SystemExit("ML NOT RUN: large Gold requires existing full-data gates")
    example = (directory / "request.json").relative_to(ROOT).as_posix()
    run(
        "gold-check", ["python", "-m", "ml.check_gold", "--example", example], directory
    )
    run(
        "targeted",
        [
            "python",
            "-m",
            "pytest",
            "tests/test_ml.py",
            "-p",
            "no:cacheprovider",
            "--tb=short",
        ],
        directory,
    )
    run("train", ["python", "-m", "ml.train"], directory)
    run("reload", ["python", "-m", "ml.model_service", "--input", example], directory)
    run(
        "regression",
        ["python", "-m", "pytest", "-p", "no:cacheprovider", "--tb=short"],
        directory,
    )
    after = {"raw": query(RAW_SUMMARY), "gold": query(GOLD_SUMMARY)}
    save(directory / "database-after.json", after)
    if before != after:
        raise RuntimeError("Database changed during ML verification")
    print("Raw/Gold preserved; ML verification PASS", flush=True)


if __name__ == "__main__":
    main()
