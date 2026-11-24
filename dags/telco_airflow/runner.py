"""Run one complete Telco workflow on the Linux/WSL Docker client host."""

import fcntl
import logging
import os
import re
import subprocess
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ("docker", "compose", "-f", "docker-compose.yml")
WORKLOAD_CONTAINER = "telco-phase5-workload"
WORKLOAD_LABEL = "telco.phase5.launch"
MIB = 1024**2
MIN_LINUX_AVAILABLE = 2048 * MIB
MIN_WINDOWS_AVAILABLE = 1536 * MIB
MIN_ENGINE_TOTAL = 2560 * MIB
MIN_DATA_CONNECTIONS = 8

# Use the data service's existing credentials without printing them or passing
# them as host command arguments. The query includes its own connection.
CONNECTION_CHECK = """
set -eu
export PGPASSWORD="$POSTGRES_PASSWORD" PGCONNECT_TIMEOUT=5
export PGOPTIONS="-c statement_timeout=5000"
exec psql -XAtw -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -v ON_ERROR_STOP=1 -c "
    select current_setting('max_connections')::int
         - current_setting('superuser_reserved_connections')::int
         - current_setting('reserved_connections')::int
         - count(*)
    from pg_stat_activity where backend_type = 'client backend'
  "
"""


def command(args, *, timeout=20, capture=True):
    try:
        result = subprocess.run(
            args,
            cwd=ROOT,
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=capture,
            timeout=timeout,
            check=True,
        )
    except subprocess.CalledProcessError as exc:
        if capture and exc.stderr:
            logging.error("%s", exc.stderr.rstrip())
        raise RuntimeError(f"{args[0]} {args[1]} exited {exc.returncode}") from exc
    return result.stdout.strip() if capture else None


def available_memory():
    meminfo = Path("/proc/meminfo").read_text()
    available = re.search(r"^MemAvailable:\s+(\d+) kB$", meminfo, re.MULTILINE)
    if available is None or int(available[1]) * 1024 < MIN_LINUX_AVAILABLE:
        raise RuntimeError("Need at least 2 GiB available Linux/WSL memory")
    kernel = Path("/proc/sys/kernel/osrelease").read_text().lower()
    if "wsl" in kernel or os.environ.get("WSL_DISTRO_NAME"):
        available_kib = command(
            (
                "powershell.exe",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$ErrorActionPreference = 'Stop'; "
                "(Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory",
            )
        )
        if int(available_kib) * 1024 < MIN_WINDOWS_AVAILABLE:
            raise RuntimeError("Need at least 1.5 GiB available Windows memory")


def workload_container(launch_id=None):
    args = ("docker", "ps", "-aq", "--filter", f"name=^/{WORKLOAD_CONTAINER}$")
    if launch_id is not None:
        args += ("--filter", f"label={WORKLOAD_LABEL}={launch_id}")
    return command(args)


def preflight():
    endpoint = os.environ.get("DOCKER_HOST")
    if not endpoint or os.environ.get("DOCKER_CONTEXT"):
        endpoint = command(
            (
                "docker",
                "context",
                "inspect",
                "--format",
                "{{.Endpoints.docker.Host}}",
            )
        )
    if not endpoint.startswith("unix://"):
        raise RuntimeError("Select the local Docker Unix socket context")
    if workload_container():
        raise RuntimeError(f"Inspect the leftover {WORKLOAD_CONTAINER} before retrying")
    available_memory()
    engine_memory = int(command(("docker", "info", "--format", "{{.MemTotal}}")))
    if engine_memory < MIN_ENGINE_TOTAL:
        raise RuntimeError("Need a local Docker engine with at least 2.5 GiB RAM")
    postgres = command((*COMPOSE, "ps", "-q", "postgres"))
    if not postgres or "\n" in postgres:
        raise RuntimeError("Start exactly one Telco PostgreSQL service")
    health = command(
        ("docker", "inspect", "--format", "{{.State.Health.Status}}", postgres)
    )
    if health != "healthy":
        raise RuntimeError(f"Telco PostgreSQL is {health}")
    free_connections = command(
        (
            *COMPOSE,
            "exec",
            "-T",
            "postgres",
            "sh",
            "-c",
            CONNECTION_CHECK,
        )
    )
    if int(free_connections) < MIN_DATA_CONNECTIONS:
        raise RuntimeError("Need at least 8 free non-reserved data DB connections")


def run_workload(service, profile, args, *, timeout):
    preflight()
    compose = (*COMPOSE, "-f", f"docker-compose.{service}.yml", "--profile", profile)
    # Compose can build an absent local image even with --pull never.
    image = command((*compose, "config", "--images", service))
    if len(image.split()) != 1:
        raise RuntimeError(f"Expected one Compose image for {service}")
    try:
        command(("docker", "image", "inspect", "--format", "{{.Id}}", image))
    except RuntimeError as exc:
        raise RuntimeError(f"Build the {service} image before running Airflow") from exc
    launch_id = uuid4().hex
    launcher = (
        *compose,
        "run",
        "--rm",
        "--no-deps",
        "--pull",
        "never",
        "-T",
        "--interactive=false",
        "--name",
        WORKLOAD_CONTAINER,
        "--label",
        f"{WORKLOAD_LABEL}={launch_id}",
        service,
        *args,
    )
    logging.info("Running %s: %s", service, " ".join(args))
    try:
        command(launcher, timeout=timeout, capture=False)
    except BaseException:
        # A killed CLI can leave the daemon-side workload running. Use the
        # reserved name to find it and the immutable ID to stop that instance.
        try:
            container_id = workload_container(launch_id)
            if container_id:
                command(("docker", "stop", "--time", "10", container_id))
        except Exception:
            logging.exception("Inspect %s before retrying", WORKLOAD_CONTAINER)
        raise


def run_pipeline(steps):
    # Keep the lock for the whole sequence, including gaps between containers.
    # The deployment uses a single scheduler and a local AIRFLOW_HOME.
    lock = Path(os.environ["AIRFLOW_HOME"]) / "telco-workloads.lock"
    with lock.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another Telco Airflow workflow holds the lock") from exc
        for service, profile, args, timeout in steps:
            run_workload(service, profile, args, timeout=timeout)


GOLD_CHECK = ("ml", "ml", ("python", "-m", "ml.check_gold"), 300)


def batch_pipeline():
    run_pipeline(
        (
            ("batch", "batch", ("python", "-m", "spark.batch_etl", "--load"), 2700),
            ("dbt", "gold", ("dbt", "build", "--profiles-dir", "."), 900),
            ("dbt", "gold", ("dbt", "test", "--profiles-dir", "."), 600),
            GOLD_CHECK,
        )
    )


def ml_pipeline():
    run_pipeline(
        (
            GOLD_CHECK,
            ("ml", "ml", ("python", "-m", "ml.train"), 1800),
        )
    )
