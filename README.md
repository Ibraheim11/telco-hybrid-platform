# Telecom Customer Churn Hybrid Data & ML Platform

Route Academy LLMOps Assignment 05 V2. **Phases 1-3:** repository foundation,
dataset validation, unchanged Bronze, real PySpark customer-day Silver Parquet,
atomic PostgreSQL raw ingestion, and historical dbt Gold features. Airflow,
streaming, ML and API/UI remain future phases. Actual verification results are recorded in docs/validation.md.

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

## Phase 2 batch workflow

The default uv environment installs the small PostgreSQL driver and development
tools. PySpark 3.5.3 is in the optional `batch` dependency group. The supported
local execution route is the isolated Java 17/Python 3.11 batch container; Java
does not need to be installed on Windows/WSL. No Pandas substitution is used.

Validate all original CSVs from PowerShell (no Java/database required):

```powershell
uv run --locked python -m scripts.validate_dataset --expect-supplied
```

Omit `--expect-supplied` for small key-consistent fixtures or a different-sized
dataset using the same contract. Validation streams records, stores uniqueness
and customer-key indexes in temporary SQLite, and reports at most 30 example
errors plus a full error count. Invalid inputs and conflicting event IDs abort
before publication/ingestion. Identical event repeats are counted and deduplicated.

Build once, then run fixture tests before a full batch. The base Compose still
contains only PostgreSQL; the second file opts into a one-shot local Spark runner.

```powershell
docker compose -f docker-compose.yml -f docker-compose.batch.yml --profile batch build batch
docker compose up -d --wait postgres
docker compose -f docker-compose.yml -f docker-compose.batch.yml --profile batch run batch python -m pytest -p no:cacheprovider
# Only after checking host and WSL free memory:
docker compose -f docker-compose.yml -f docker-compose.batch.yml --profile batch run batch python -m spark.batch_etl --expect-supplied --load
docker compose stop postgres
```

Omit `--load` to publish only Bronze/Silver. The batch runner receives database
settings from Compose; source code and source CSVs are mounted read-only, with
only Bronze/Silver/runtime directories writable. Run containers are retained for
inspection; no persistent volumes are removed. `runtime/` is ignored local output.

The Spark runner is limited to 1 CPU and 1536 MiB with no additional swap; the JVM
heap is 512 MiB, local[1], four shuffle partitions, 16 MiB input partitions, no
automatic broadcast join and no Spark UI. PostgreSQL remains capped at 384 MiB.
Check `docker stats --no-stream`, host free memory and WSL `free -b` before full
execution. Do not assume that these limits prove the full workload fits safely.

Bronze uses an input-SHA directory and verifies byte-identical copies. Silver
uses an input/code fingerprint, unique attempt directories, and a completed.json
manifest with Parquet checksums. Repeated successful runs verify/reuse existing
outputs. Incomplete attempts are preserved and a new attempt is used; outputs
are never overwritten or automatically deleted.

Raw loading streams Parquet rows into PostgreSQL temporary staging tables with
COPY, then inserts both tables in one transaction. Existing equal rows are no-ops;
materially different values at an existing key cause rollback, preserving user data.
Daily double measures allow max(1e-9 absolute, 1e-12 relative) summation roundoff;
accepted differences preserve the existing value. Other fields compare exactly.
Unrelated rows remain untouched. No DELETE, TRUNCATE or additive retry updates
are used. Intentional source corrections require a separately approved migration.

Snapshot = maximum historical activity_date. The inclusive 30-day window ends on
that date. Daily averages in the future Gold phase use sums in that window divided
by the number of distinct observed source dates in it, not active customer days
and not an assumed 30-day complete history. For the supplied data this is 12.
Missing historical days are not manufactured. Silver retains all observed
customer-days; no live table is read. See docs/decisions.md for the exact contract.

## Verification and next phases

The tests retain all Phase 1 checks and add validation errors, duplicate handling,
calendar-window semantics, Bronze hashes, real Spark aggregation/Parquet, and
transactional database loading. Spark/PostgreSQL tests skip unless explicitly
enabled with TELCO_TEST_SPARK=1 / TELCO_TEST_POSTGRES=1; the batch runner enables
both. A skipped test is not a pass. Database fixtures use rollback-only isolated
schemas and do not insert into production raw tables. infra/verify.sql remains
available for the Phase 1 relational checks.

See [validation results](docs/validation.md) for commands actually run and remaining
limits. CI is prepared locally and has not run on GitHub. Git hooks are provided
but not installed automatically; run `uv run --locked pre-commit install` when desired.

Next: separate training
DAG/model artifacts; real Kafka + Spark Structured Streaming; hybrid worker; API/UI;
end-to-end evidence. Phase 1 does not claim these later assignment requirements pass.

### Monitored integration runner (Windows host)

Run the tracked runner from this repository, using the existing Docker image and
PostgreSQL volume. It reads credentials through Compose; none belong in arguments
or evidence. WSL uses its configured default distribution, without a hardcoded
machine path or distribution name.

```powershell
uv run --locked python -m scripts.run_integration check
# Start PostgreSQL and wait for its health check before tests:
docker compose up -d --wait postgres
uv run --locked python -m scripts.run_integration tests
# Full data is optional and remains NOT TESTED until actually executed:
uv run --locked python -m scripts.run_integration full
docker compose stop postgres
```

`check` measures the full-data gate without starting containers. `full` requires
at least 1,610,612,736 bytes available on Windows and 2,147,483,648 bytes in WSL,
rechecks before each run, and executes one batch plus one rerun. `tests` has a
separate fixture-only admission gate of 768 MiB host / 1 GiB WSL. Both modes
stop their own batch container if host availability falls below 300 MiB or
PostgreSQL becomes unhealthy. Container hard limits remain unchanged. Probes
fail closed; this runner must run on Windows to measure physical host RAM rather
than mistaking WSL RAM for host capacity.

Every invocation gets a unique ignored `runtime/integration-<id>/` directory with
gate decisions, logs, samples (Docker memory/PIDs and PostgreSQL health), exit and
OOM evidence. Containers and attempts are retained. The runner neither starts
nor stops PostgreSQL automatically. A denied gate is NOT RUN, never PASS.

Silver completion uses a flushed/fsynced sibling temporary file and `os.replace`.
Pending files never signal completion. Malformed markers are renamed to unique
`completed-invalid-*.json` records for diagnosis before a new immutable attempt;
changed completed Parquet is refused. Existing attempts are preserved.

## Phase 3: dbt historical Gold

The optional `gold` dependency group pins dbt Core/Postgres separately from Spark.
The supported bounded route is the dbt-only image; no Java, Spark or extra
persistent service is started for Gold. Source credentials remain in ignored
`.env`; Compose passes the password through a dbt-secret environment variable.

```powershell
docker compose -f docker-compose.yml -f docker-compose.dbt.yml --profile gold build dbt
docker compose up -d --wait postgres
# Windows host: checks memory, runs debug/parse/compile/build/test/rebuild,
# compares raw/Gold fingerprints and records telemetry under runtime/gold-<id>/:
uv run --locked python -m scripts.verify_gold
docker compose stop postgres
```

For individual dbt commands replace `build` below with `debug`, `parse`,
`compile` or `test`. This direct command has container caps but the Python
verification runner adds host-memory and health monitoring.

```powershell
docker compose -f docker-compose.yml -f docker-compose.dbt.yml --profile gold run --no-deps dbt dbt build --profiles-dir .
```

Staging views are `analytics_staging.stg_customers` and `stg_daily_activity`.
The contracted Gold table is `analytics.customer_churn_features`: exactly one
row per profile, the exact 12 feature names, plus customer_id, snapshot_date and
churned. Snapshot is the maximum loaded historical date; averages divide window
sums by globally observed dates in snapshot-29 through snapshot. No historical
live-event join or wall-clock feature is used. Recency uses all history; no-history
customers receive 30, and zero window aggregates. Empty historical input fails
instead of inventing a snapshot. See docs/decisions.md for types and assumptions.

Native dbt unit tests exercise gapped coverage and inactive customers without
changing raw. Data tests enforce the schema and reconcile Gold to raw. The
verification runner builds twice, compares exact sorted-row fingerprints and
confirms raw profiles, daily data, live events and predictions did not change.
Results are scoped to the loaded subset; full-data Spark/PostgreSQL and full-data
Gold are NOT TESTED until explicitly executed and recorded in docs/validation.md.

An optional host installation is `uv sync --locked --group gold`. For direct host
use, export DBT_ENV_SECRET_POSTGRES_PASSWORD securely from your local environment
and use `--project-dir dbt/telco --profiles-dir dbt/telco`; dbt does not auto-load
.env. Container verification is the route exercised here.
