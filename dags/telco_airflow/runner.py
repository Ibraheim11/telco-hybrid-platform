"""Run one complete Telco workflow on the Linux/WSL Docker client host."""

import argparse
import fcntl
import json
import logging
import os
import re
import subprocess
import time
from contextlib import contextmanager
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


def workload_container(launch_id=None, *, timeout=20):
    args = (
        "docker",
        "ps",
        "-aq",
        "--no-trunc",
        "--filter",
        f"name=^/{WORKLOAD_CONTAINER}$",
    )
    if launch_id is not None:
        args += ("--filter", f"label={WORKLOAD_LABEL}={launch_id}")
    container = command(args, timeout=timeout)
    if container and not re.fullmatch(r"[0-9a-f]{64}", container):
        raise RuntimeError("Unexpected Docker workload ID")
    return container


def engine_id():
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
    identity = command(("docker", "info", "--format", "{{.ID}}"))
    if not identity:
        raise RuntimeError("Docker engine did not return an identity")
    return identity


def preflight():
    identity = engine_id()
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
    return identity


class WorkloadCancelled(RuntimeError):
    """Airflow requested termination of this workflow."""


class WorkloadLifecycle:
    def __init__(self):
        self.cancelled = False
        self.cleaning = False

    def cancel(self):
        first_request = not self.cancelled
        self.cancelled = True
        if first_request and not self.cleaning:
            self.check_cancelled()

    def check_cancelled(self):
        if self.cancelled:
            raise WorkloadCancelled("Telco workload cancellation requested")


def lease_path():
    return Path(os.environ["AIRFLOW_HOME"]) / "telco-workload-owner.json"


def sync_lease_directory(path):
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_lease(engine, token):
    path = lease_path()
    # Exclusive creation also makes a partial write fail closed after a crash.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump({"engine": engine, "token": token}, stream)
        stream.flush()
        os.fsync(stream.fileno())
    sync_lease_directory(path)


def verify_lease(engine, token):
    lease = json.loads(lease_path().read_text())
    if lease != {"engine": engine, "token": token}:
        raise RuntimeError("Workload lease ownership mismatch")


def clear_lease(engine, token):
    verify_lease(engine, token)
    path = lease_path()
    path.unlink()
    sync_lease_directory(path)


def removal_timeout():
    value = os.environ.get("TELCO_DOCKER_REMOVAL_TIMEOUT_SECONDS", "120")
    if not re.fullmatch(r"[0-9]+", value) or not 1 <= int(value) <= 600:
        raise ValueError("TELCO_DOCKER_REMOVAL_TIMEOUT_SECONDS must be 1–600 seconds")
    return int(value)


def cleanup_workload(engine, token, *, container=None, allow_running=True):
    budget = removal_timeout()
    verify_lease(engine, token)
    if engine_id() != engine:
        raise RuntimeError("Docker engine changed; workload ownership retained")
    project = json.loads(command((*COMPOSE, "config", "--format", "json")))["name"]
    if not isinstance(project, str) or not project:
        raise RuntimeError("Missing Compose project")
    observed = workload_container()
    if container is not None and observed and observed != container:
        raise RuntimeError("Workload container identity changed")
    container = container or observed

    def verify_absent(query=command):
        verify_lease(engine, token)
        if query(("docker", "info", "--format", "{{.ID}}")) != engine:
            raise RuntimeError("Docker engine changed; workload ownership retained")
        current_project = json.loads(query((*COMPOSE, "config", "--format", "json")))[
            "name"
        ]
        if current_project != project:
            raise RuntimeError("Compose project changed; workload ownership retained")
        named = query(
            (
                "docker",
                "ps",
                "-aq",
                "--no-trunc",
                "--filter",
                f"name=^/{WORKLOAD_CONTAINER}$",
            )
        )
        exact = (
            query(("docker", "ps", "-aq", "--no-trunc", "--filter", f"id={container}"))
            if container
            else ""
        )
        if named and named != container:
            raise RuntimeError("Workload container identity changed")
        return not named and not exact

    if not observed:
        if not verify_absent():
            raise RuntimeError("Workload absence could not be verified")
        return
    data = json.loads(
        command(("docker", "inspect", "--format", "{{json .}}", container))
    )
    labels = data["Config"]["Labels"]
    if (
        data["Id"] != container
        or data["Name"] != "/" + WORKLOAD_CONTAINER
        or labels.get(WORKLOAD_LABEL) != token
        or labels.get("com.docker.compose.project") != project
    ):
        raise RuntimeError("Workload container ownership could not be verified")
    verify_lease(engine, token)
    running = data["State"]["Running"]
    if running is True:
        if not allow_running:
            raise RuntimeError("Recovery requires a stopped disposable container")
        command(("docker", "kill", "--signal", "KILL", container), timeout=20)
    elif running is not False:
        raise RuntimeError("Unknown workload container state")
    # Non-forced removal refuses a running container. A timed-out client can
    # leave a daemon-side removal pending: observe only, never issue another rm.
    try:
        command(("docker", "rm", container), timeout=budget)
    except subprocess.TimeoutExpired:
        end = time.monotonic() + 10

        def query(args):
            return command(args, timeout=min(2, remaining_budget(end)))

        for attempt in range(4):
            if verify_absent(query):
                logging.warning("Late workload removal verified for %s", container)
                return
            if attempt < 3:
                time.sleep(min(1, remaining_budget(end)))
        raise
    if not verify_absent():
        raise RuntimeError("Workload removal could not be verified")


def launch_timeout():
    value = os.environ.get("TELCO_DOCKER_LAUNCH_TIMEOUT_SECONDS", "60")
    if not re.fullmatch(r"[0-9]+", value) or not 1 <= int(value) <= 300:
        raise ValueError("TELCO_DOCKER_LAUNCH_TIMEOUT_SECONDS must be 1–300 seconds")
    return int(value)


def remaining_budget(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Overall workload deadline exhausted")
    return remaining


def reconcile_launch(engine, token, deadline):
    """Read-only, bounded observation; absence never authorizes retry or cleanup."""
    end = min(deadline, time.monotonic() + 10)

    def query(args):
        return command(args, timeout=min(2, remaining_budget(end)))

    try:
        if query(("docker", "info", "--format", "{{.ID}}")) != engine:
            raise RuntimeError("Docker engine changed")
        config = json.loads(query((*COMPOSE, "config", "--format", "json")))
        project = config["name"]
        if not isinstance(project, str) or not project:
            raise ValueError("Missing Compose project")
        # A daemon create may finish after the client is killed. All observations
        # stay inside this small budget and cannot start, remove or reuse it.
        for attempt in range(4):
            ids = query(
                (
                    "docker",
                    "ps",
                    "-aq",
                    "--no-trunc",
                    "--filter",
                    f"name=^/{WORKLOAD_CONTAINER}$",
                )
            )
            if ids:
                if not re.fullmatch(r"[0-9a-f]{64}", ids):
                    raise ValueError("Unexpected container ID")
                data = json.loads(
                    query(("docker", "inspect", "--format", "{{json .}}", ids))
                )
                labels = data["Config"]["Labels"]
                if (
                    data["Id"] != ids
                    or data["Name"] != "/" + WORKLOAD_CONTAINER
                    or labels.get(WORKLOAD_LABEL) != token
                    or labels.get("com.docker.compose.project") != project
                ):
                    raise RuntimeError("Container ownership mismatch")
                logging.error(
                    "Uncertain launch: observed owned container %s; "
                    "state=%s; lease retained",
                    ids,
                    data["State"]["Status"],
                )
                return ids
            if attempt < 3:
                time.sleep(min(1, remaining_budget(end)))
    except (
        RuntimeError,
        TimeoutError,
        subprocess.TimeoutExpired,
        ValueError,
        KeyError,
        TypeError,
    ):
        logging.exception("Launch reconciliation incomplete; lease retained")
    logging.error("Creation remains unresolved; lease retained; do not retry")
    return None


def run_workload(service, profile, args, *, timeout, lifecycle):
    startup_timeout = launch_timeout()
    removal_timeout()  # Reject invalid cleanup settings before creating anything.
    engine = preflight()
    compose = (*COMPOSE, "-f", f"docker-compose.{service}.yml", "--profile", profile)
    image = command((*compose, "config", "--images", service))
    if len(image.split()) != 1:
        raise RuntimeError(f"Expected one Compose image for {service}")
    try:
        command(("docker", "image", "inspect", "--format", "{{.Id}}", image))
    except RuntimeError as exc:
        raise RuntimeError(f"Build the {service} image before running Airflow") from exc

    token = uuid4().hex
    write_lease(engine, token)
    confirmed = False
    workload_error = None
    try:
        lifecycle.check_cancelled()
        logging.info("Running %s: %s", service, " ".join(args))
        deadline = time.monotonic() + timeout
        # Start an inert container first. A late Docker create cannot start
        # training before its ownership is verified. The idle process also
        # bounds container lifetime if the worker or Docker client disappears.
        container = command(
            (
                *compose,
                "run",
                "--detach",
                "--no-deps",
                "--pull",
                "never",
                "-T",
                "--interactive=false",
                "--name",
                WORKLOAD_CONTAINER,
                "--label",
                f"{WORKLOAD_LABEL}={token}",
                "--entrypoint",
                "sleep",
                service,
                str(timeout + 30),
            ),
            timeout=min(startup_timeout, remaining_budget(deadline)),
        )
        remaining_budget(deadline)
        if (
            not container
            or workload_container(token, timeout=min(20, remaining_budget(deadline)))
            != container
        ):
            raise RuntimeError("Cannot confirm detached workload ownership")
        confirmed = True
        lifecycle.check_cancelled()
        command(
            ("docker", "exec", container, *args),
            timeout=remaining_budget(deadline),
            capture=False,
        )
    except BaseException as exc:
        workload_error = exc
        if isinstance(exc, subprocess.TimeoutExpired) and not confirmed:
            reconcile_launch(engine, token, deadline)
        raise
    finally:
        lifecycle.cleaning = True
        try:
            if confirmed:
                cleanup_workload(engine, token, container=container)
                clear_lease(engine, token)
            else:
                logging.error("Launch outcome uncertain; workload ownership retained")
        except Exception as cleanup_error:
            logging.exception("Cleanup unconfirmed; workload ownership retained")
            if workload_error is None:
                raise
            workload_error.add_note(f"Cleanup also failed: {cleanup_error}")
        finally:
            lifecycle.cleaning = False
    lifecycle.check_cancelled()


@contextmanager
def workload_lock():
    lock = Path(os.environ["AIRFLOW_HOME"]) / "telco-workloads.lock"
    with lock.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("Another Telco Airflow workflow holds the lock") from exc
        yield


def run_pipeline(steps, lifecycle):
    with workload_lock():
        if lease_path().exists():
            raise RuntimeError(
                "Unresolved Docker workload owner; recover before retrying"
            )
        for service, profile, args, timeout in steps:
            lifecycle.check_cancelled()
            run_workload(service, profile, args, timeout=timeout, lifecycle=lifecycle)


def recover_workload():
    with workload_lock():
        lease = json.loads(lease_path().read_text())
        if not re.fullmatch(r"[0-9a-f]{32}", lease["token"]):
            raise RuntimeError("Invalid workload ownership token")
        cleanup_workload(lease["engine"], lease["token"], allow_running=False)
        clear_lease(lease["engine"], lease["token"])


GOLD_CHECK = ("ml", "ml", ("python", "-m", "ml.check_gold"), 300)


def batch_pipeline(lifecycle=None):
    run_pipeline(
        (
            ("batch", "batch", ("python", "-m", "spark.batch_etl", "--load"), 2700),
            ("dbt", "gold", ("dbt", "build", "--profiles-dir", "."), 900),
            ("dbt", "gold", ("dbt", "test", "--profiles-dir", "."), 600),
            GOLD_CHECK,
        ),
        lifecycle or WorkloadLifecycle(),
    )


def ml_pipeline(lifecycle=None):
    run_pipeline(
        (
            GOLD_CHECK,
            ("ml", "ml", ("python", "-m", "ml.train"), 1800),
        ),
        lifecycle or WorkloadLifecycle(),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Recover a verified orphaned workload")
    parser.add_argument(
        "--confirm-launcher-quiesced",
        required=True,
        action="store_true",
        help="Confirm the scheduler, old task and launch clients stopped",
    )
    parser.parse_args()
    recover_workload()
