"""Run bounded dbt verification and compare raw/Gold fingerprints across builds."""

import json
import subprocess
import time
from uuid import uuid4

from app.config import ROOT
from scripts.run_integration import ABORT_MINIMUM, host_available, memory_gate

COMPOSE = [
    "docker",
    "compose",
    "-f",
    "docker-compose.yml",
    "-f",
    "docker-compose.dbt.yml",
    "--profile",
    "gold",
]
RAW_SUMMARY = """
select json_build_object(
 'customers', (select count(*) from raw.customers),
 'daily_rows', (select count(*) from raw.daily_activity),
 'events', (select sum(event_count) from raw.daily_activity),
 'snapshot', (select max(activity_date) from raw.daily_activity),
 'coverage', (select count(distinct activity_date) from raw.daily_activity
    where activity_date >= (select max(activity_date)-29 from raw.daily_activity)),
 'customers_hash', (select md5(string_agg(md5(c::text), '' order by customer_id))
    from raw.customers c),
 'daily_hash', (select md5(string_agg(md5(d::text), ''
    order by customer_id,activity_date))
    from raw.daily_activity d),
 'live_hash', (select md5(string_agg(md5(e::text), '' order by event_id))
    from raw.live_events e),
 'predictions_hash', (select md5(string_agg(md5(p::text), '' order by customer_id))
    from serving.predictions p)
);
"""
GOLD_SUMMARY = """
select json_build_object(
 'rows', count(*), 'customers', count(distinct customer_id),
 'snapshot_min', min(snapshot_date), 'snapshot_max', max(snapshot_date),
 'minutes_sum', sum(avg_daily_minutes), 'data_gb_sum', sum(avg_daily_data_gb),
 'support_calls', sum(support_calls_30d), 'late_payments', sum(late_payments_30d),
 'no_history', count(*) filter (where not exists(
    select 1 from raw.daily_activity d where d.customer_id=g.customer_id)),
 'fingerprint', md5(string_agg(md5(g::text), '' order by customer_id))
) from analytics.customer_churn_features g;
"""


def command(args, **kwargs):
    return subprocess.run(
        args, cwd=ROOT, capture_output=True, text=True, timeout=20, check=True, **kwargs
    )


def query(sql):
    result = command(
        COMPOSE
        + [
            "exec",
            "-T",
            "postgres",
            "sh",
            "-c",
            'psql -X -A -t -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1',
        ],
        input=sql,
    )
    return json.loads(result.stdout)


def save(path, value):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)


def run_dbt(label, args, directory):
    gate = memory_gate(full=False)
    save(directory / f"{label}-gate.json", gate)
    if not gate["allowed"]:
        raise RuntimeError("dbt NOT RUN: fixture memory gate failed")
    name = f"telco-gold-{label}-{uuid4().hex[:8]}"
    relative = directory.relative_to(ROOT).as_posix()
    cmd = COMPOSE + [
        "run",
        "--no-deps",
        "--name",
        name,
        "-e",
        f"DBT_TARGET_PATH=/workspace/{relative}/target-{label}",
        "-e",
        f"DBT_LOG_PATH=/workspace/{relative}/logs-{label}",
        "dbt",
        "dbt",
        *args,
        "--profiles-dir",
        ".",
    ]
    evidence = {"command": cmd, "container": name, "samples": [], "gate": gate}
    start = time.monotonic()
    with (directory / f"{label}.log").open("x", encoding="utf-8") as log:
        process = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        try:
            while process.poll() is None:
                free = host_available()
                stats = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{json .}}", name],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                health = command(COMPOSE + ["ps", "--format", "json", "postgres"])
                evidence["samples"].append(
                    {
                        "seconds": round(time.monotonic() - start, 2),
                        "host_available_bytes": free,
                        "docker_stats": stats.stdout.strip(),
                        "postgres": health.stdout.strip(),
                    }
                )
                status = json.loads(health.stdout)
                if free < ABORT_MINIMUM or status.get("Health") != "healthy":
                    raise RuntimeError("Aborted: host RAM or PostgreSQL health")
                time.sleep(1)
            if process.returncode:
                raise RuntimeError(
                    f"dbt {label} failed; see {directory / (label+'.log')}"
                )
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
                    "pids={{.HostConfig.PidsLimit}} memory={{.HostConfig.Memory}}",
                ]
            )
            evidence["state"] = state.stdout.strip()
            save(directory / f"{label}-metrics.json", evidence)
    print(f"{label}: PASS", flush=True)


def main():
    directory = ROOT / "runtime" / f"gold-{uuid4().hex}"
    directory.mkdir(parents=True)
    print(f"Evidence: {directory}", flush=True)
    before = query(RAW_SUMMARY)
    save(directory / "raw-before.json", before)
    for label in ("debug", "parse", "compile", "build", "test"):
        run_dbt(label, [label], directory)
    first = query(GOLD_SUMMARY)
    save(directory / "gold-first.json", first)
    run_dbt("build-repeat", ["build"], directory)
    second, after = query(GOLD_SUMMARY), query(RAW_SUMMARY)
    save(directory / "gold-repeat.json", second)
    save(directory / "raw-after.json", after)
    if first != second or before != after:
        raise RuntimeError("Gold is not deterministic or raw data changed")
    if first["rows"] != before["customers"] or first["customers"] != first["rows"]:
        raise RuntimeError("Gold customer count differs")
    print(
        json.dumps(
            {
                "gold": second,
                "raw_preserved": True,
                "deterministic": True,
                "evidence": str(directory),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
