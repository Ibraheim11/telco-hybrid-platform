"""Resource-bounded Compose integration with retained logs and memory evidence."""

import argparse
import ctypes
import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from uuid import uuid4

from app.config import ROOT

HOST_MINIMUM = 1536 * 1024**2
WSL_MINIMUM = 2 * 1024**3
ABORT_MINIMUM = 300 * 1024**2
COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "docker-compose.batch.yml",
    "--profile",
    "batch",
]


def command(args, **kwargs):
    return subprocess.run(
        args, cwd=ROOT, capture_output=True, text=True, timeout=20, **kwargs
    )


def host_available():
    if os.name != "nt":
        raise RuntimeError("Run on Windows to verify physical host RAM, not WSL RAM")

    class Memory(ctypes.Structure):
        _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong)] + [
            (name, ctypes.c_ulonglong)
            for name in (
                "total",
                "available",
                "totalpage",
                "availablepage",
                "totalvirtual",
                "availablevirtual",
                "extended",
            )
        ]

    memory = Memory()
    memory.length = ctypes.sizeof(memory)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(memory)):
        raise RuntimeError("Cannot inspect physical host RAM")
    return memory.available


def memory_gate(full=True):
    result = command(["wsl", "--exec", "cat", "/proc/meminfo"])
    match = re.search(r"^MemAvailable:\s+(\d+)", result.stdout, re.M)
    host = host_available()
    wsl = int(match[1]) * 1024 if result.returncode == 0 and match else 0
    # Fixture runs are smaller; full-data thresholds are unchanged.
    host_min = HOST_MINIMUM if full else 768 * 1024**2
    wsl_min = WSL_MINIMUM if full else 1024**3
    return {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "host_available_bytes": host,
        "wsl_available_bytes": wsl,
        "minimum_host_available_bytes": host_min,
        "minimum_wsl_available_bytes": wsl_min,
        "allowed": host >= host_min and wsl >= wsl_min,
    }


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)


def run(label, arguments, evidence_dir, full=False):
    gate = memory_gate(full)
    save(evidence_dir / f"{label}-gate.json", gate)
    if not gate["allowed"]:
        print(f"{label}: NOT RUN - memory gate failed", flush=True)
        return False
    postgres = command(COMPOSE + ["ps", "-q", "postgres"])
    if postgres.returncode or not postgres.stdout.strip():
        raise RuntimeError("Start the existing PostgreSQL container before integration")
    health = command(
        [
            "docker",
            "inspect",
            postgres.stdout.strip(),
            "--format",
            "{{.State.Health.Status}}",
        ]
    )
    if health.returncode or health.stdout.strip() != "healthy":
        raise RuntimeError("PostgreSQL is not healthy")
    name = f"telco-phase2-{label}-{uuid4().hex[:8]}"
    args = COMPOSE + ["run", "--no-deps", "--name", name, "batch"] + arguments
    evidence = {"container": name, "command": args, "samples": [], "gate": gate}
    start = time.monotonic()
    with (evidence_dir / f"{label}.log").open("x", encoding="utf-8") as log:
        process = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        try:
            while process.poll() is None:
                free = host_available()
                stats = command(
                    [
                        "docker",
                        "stats",
                        "--no-stream",
                        "--format",
                        "{{json .}}",
                        name,
                    ]
                )
                health = command(
                    [
                        "docker",
                        "inspect",
                        postgres.stdout.strip(),
                        "--format",
                        "{{.State.Health.Status}}",
                    ]
                )
                evidence["samples"].append(
                    {
                        "seconds": round(time.monotonic() - start, 2),
                        "host_available_bytes": free,
                        "docker_stats": stats.stdout.strip(),
                        "postgres_health": health.stdout.strip(),
                    }
                )
                if (
                    free < ABORT_MINIMUM
                    or health.returncode
                    or (health.stdout.strip() != "healthy")
                ):
                    raise RuntimeError("Aborted: low host RAM or unhealthy PostgreSQL")
                time.sleep(2)
            if process.returncode:
                raise RuntimeError(f"Integration exited {process.returncode}; see log")
        finally:
            if process.poll() is None:
                command(["docker", "stop", "-t", "5", name])
            evidence["exit_code"] = process.wait(timeout=30)
            evidence["elapsed_seconds"] = round(time.monotonic() - start, 2)
            state = command(
                [
                    "docker",
                    "inspect",
                    name,
                    "--format",
                    "exit={{.State.ExitCode}} OOM={{.State.OOMKilled}} "
                    "pids_limit={{.HostConfig.PidsLimit}} "
                    "memory={{.HostConfig.Memory}}",
                ]
            )
            evidence["container_state"] = state.stdout.strip()
            save(evidence_dir / f"{label}-metrics.json", evidence)
    print(f"{label}: PASS; evidence {evidence_dir}", flush=True)
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["check", "tests", "full"])
    args = parser.parse_args()
    directory = ROOT / "runtime" / f"integration-{uuid4().hex}"
    directory.mkdir(parents=True)
    gate = memory_gate(full=args.mode != "tests")
    save(directory / "initial-gate.json", gate)
    print(json.dumps(gate), flush=True)
    print(f"Evidence: {directory}", flush=True)
    if args.mode == "check":
        return
    if not gate["allowed"]:
        raise SystemExit("NOT RUN: memory gate failed")
    if args.mode == "tests":
        if not run(
            "tests",
            ["python", "-m", "pytest", "-p", "no:cacheprovider", "--tb=short"],
            directory,
        ):
            raise SystemExit("NOT RUN: prelaunch gate failed")
    else:
        batch = ["python", "-m", "spark.batch_etl", "--expect-supplied", "--load"]
        for label in ("full-first", "full-rerun"):
            if not run(label, batch, directory, full=True):
                raise SystemExit("NOT RUN: prelaunch gate failed")


if __name__ == "__main__":
    main()
