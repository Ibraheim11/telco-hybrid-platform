# Telecom Customer Churn Hybrid Data & ML Platform

Route Academy LLMOps Assignment 05 V2. **Phase 1 only:** repository, source
provenance, Python tools, PostgreSQL DDL and a bounded PostgreSQL Compose service.
No ingestion, dbt models, DAGs, Kafka/Spark jobs, training, scoring or API/UI exists yet.

## Inputs and layout

Keep the original PDF/ZIP at the root, unchanged and ignored by Git. Obtain them
separately from the course. [Source distribution](docs/source-data.md) explains the
checksum manifest, restore procedure and local-only dataset policy.

Required directories are present under data/{source,bronze,silver,checkpoints},
spark, dags, dbt/telco, infra, scripts, artifacts, kafka_demo, ml, workers, app, ui,
tests and .github/workflows. Empty future-phase directories have .gitkeep files.
The full unmodified starter is under ignored vendor/starter/Telecom_Churn;
working source CSV copies are under ignored data/source.

The managed sandbox initially created .git under its Windows identity. Normal
Windows Git may report dubious ownership. Use a command-scoped exception only
for this verified workspace, for example:
`git -c safe.directory='D:/AI&MlL/telco-hybrid-platform' status`.
No global safe.directory setting was changed. Correcting .git ownership under the
user account was denied by Windows; this environment limitation remains documented.

## Windows PowerShell setup

Prerequisites: Git, uv 0.13.7 (tested), Python 3.11.18, Docker Desktop with Linux
containers and Compose. Start in this repository; quote its path because it has &.

```powershell
Set-Location -LiteralPath 'D:\AI&MlL\telco-hybrid-platform'
uv sync --locked
uv run --locked python -m scripts.restore_starter
New-Item -ItemType Directory -Path tmp -Force | Out-Null
$env:PYTEST_DEBUG_TEMPROOT = Join-Path (Get-Location) 'tmp'
uv run --locked python -m pytest
uv run --locked python -m ruff check .
uv run --locked python -m black --check .
```

From WSL use `/mnt/d/AI&MlL/telco-hybrid-platform` and a distinct environment:
`UV_PROJECT_ENVIRONMENT=.venv-wsl uv sync --locked`. Do not share a Windows
virtualenv with Linux. These WSL setup commands have not been tested in Phase 1.

## PostgreSQL

This workspace already has an ignored .env with a generated local password; retain it
for the existing database volume. On a new clone, copy .env.example to .env and replace
the password placeholder locally. Alternatively
set POSTGRES_PASSWORD in the process environment. There is no default password.
Do not paste credentials into reports or commit .env. Host clients use localhost:5433;
future Compose clients use postgres:5432. app/config.py provides shared feature names
and environment settings without connecting to a database. It does not auto-load
.env; Compose does. Python callers must export their settings explicitly.
The instructor's demo-default configuration is retained under vendor and is not used.

```powershell
docker compose config --quiet
docker compose up -d --wait postgres
docker compose ps
docker stats --no-stream
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/01-init.sql'
Get-Content -Raw infra/verify.sql | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1'
docker compose stop postgres
```

In bash/WSL, use `< infra/verify.sql` instead of the PowerShell Get-Content pipe.

Initialization creates raw.customers, customer-day raw.daily_activity,
raw.live_events and serving.predictions plus analytics schema. Gold is dbt-owned
in a later phase. The SQL can be reapplied without dropping data. Entrypoint SQL
runs automatically only for an empty PostgreSQL volume. Do not delete storage to
reapply it. [Decisions](docs/decisions.md) documents grains, keys and deferred contracts.

## Verification and next phases

The tests check restoration safety/collisions, instructor checksums, required
directories and Compose limits. infra/verify.sql checks relational behavior in a
transaction that rolls back its synthetic fixtures. CI runs tools and Compose
validation; it does not contain instructor datasets or launch PostgreSQL.

See [validation results](docs/validation.md) for commands actually run and remaining
limits. CI is prepared locally and has not run on GitHub. Git hooks are provided
but not installed automatically; run `uv run --locked pre-commit install` when desired.

Next: dataset validator and PySpark batch/Bronze/Silver; dbt Gold; separate training
DAG/model artifacts; real Kafka + Spark Structured Streaming; hybrid worker; API/UI;
end-to-end evidence. Phase 1 does not claim these later assignment requirements pass.
