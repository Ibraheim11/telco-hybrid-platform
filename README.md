# Telecom Customer Churn Hybrid Data & ML Platform

Route Academy LLMOps Assignment 05 V2. **Phases 1–7C:** repository foundation,
dataset validation, unchanged Bronze, real PySpark customer-day Silver Parquet,
atomic PostgreSQL raw ingestion, historical dbt Gold features, and a fitted
churn training/inference pipeline, local Airflow orchestration, Kafka ingestion
with Spark Structured Streaming, manual hybrid scoring, and FastAPI serving.
A local Streamlit dashboard consumes the serving API. See [validation results](docs/validation.md).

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
limits. Baseline GitHub CI succeeded; see the final acceptance section. Git hooks are provided
but not installed automatically; run `uv run --locked pre-commit install` when desired.

Later work includes real-model and end-to-end evidence.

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

## Phase 4: subset ML training and fitted-artifact inference

Gold is loaded in a read-only repeatable-read transaction. `ml.data` requires the
15-column PostgreSQL contract, one unique positive customer ID per row, one date
snapshot, finite/nonnegative numeric features, allowed categories and binary
labels. The shared ordered `app.config.FEATURES` list has exactly 12 inputs;
customer_id, snapshot_date and churned are never passed to preprocessing or the
classifier. Inputs with missing/extra keys, nulls, unknown categories or numeric
strings are rejected, not imputed or silently encoded.

```powershell
docker compose -f docker-compose.yml -f docker-compose.ml.yml --profile ml build ml
docker compose up -d --wait postgres
# Windows host; existing fixture memory gate, monitoring and preserved DB hashes:
uv run --locked python -m scripts.verify_ml
docker compose stop postgres
```

The monitored workflow runs the Gold check, focused tests, training, independent
reload CLI and regression tests. Logs, sample request, before/after database
fingerprints and memory/health evidence go to unique ignored `runtime/ml-<id>/`
directories. It refuses below the existing 768 MiB host / 1 GiB WSL admission gate
and aborts below 300 MiB host available or on unhealthy PostgreSQL. The ML
container is capped at 768 MiB, no extra swap, 1 CPU and 128 PIDs, with one native
BLAS/OpenMP thread and no joblib parallel workers. Full-data gates are unchanged.

Individual bounded commands (start PostgreSQL first for data/training):

```powershell
docker compose -f docker-compose.yml -f docker-compose.ml.yml --profile ml run --no-deps ml python -m ml.check_gold
docker compose -f docker-compose.yml -f docker-compose.ml.yml --profile ml run --no-deps ml python -m ml.train
# Export a valid example, containing features only, to ignored runtime/:
docker compose -f docker-compose.yml -f docker-compose.ml.yml --profile ml run --no-deps ml python -m ml.check_gold --example runtime/ml-request.json
# No DB access or fitting is performed by this inference command:
docker compose -f docker-compose.yml -f docker-compose.ml.yml --profile ml run --no-deps ml python -m ml.model_service --input runtime/ml-request.json
```

`--example` uses exclusive creation; choose a new filename for a repeat. The
individual commands have container caps; use the monitored workflow for host
memory/health checks. Optional host ML installation is
`uv sync --locked --group ml`; the verified native-dependency environment is the
isolated Linux ML image. Without this group, default pytest explicitly skips the
ML test module rather than pretending its tests passed.

Training uses seed 42 and a stratified 80/20 customer split, followed by up to
three stratified training-only folds. It requires at least four rows per class
and at least three per class in the training partition; smaller datasets fail
clearly. The methods select five of nine numeric features: ANOVA Filter,
logistic-regression RFE Wrapper, and L1-coefficient Embedded selection. Each fold
fits its own StandardScaler and selector. All three categorical inputs remain;
one-hot vocabularies are fixed by the source contract, not learned from test
rows. Comparison uses identical folds and highest mean CV average precision,
with deterministic Filter/Wrapper/Embedded tie order. Encoded columns and
original selected features are recorded separately for every fold and final fit.

The selected method is refitted on training rows only, then evaluated once on
the isolated holdout. The classifier is balanced L2 logistic regression,
liblinear, C=1, max_iter=1000. Prediction is 1 at p>=0.50. Risk bands remain
separate and use the existing assignment/SQL spelling: Low below 0.30, Medium
from 0.30 to below 0.70, High from 0.70. Metrics include accuracy, precision,
recall, F1, ROC-AUC, trapezoidal PR-AUC, average precision and a [0,1] confusion
matrix; undefined areas are null and undefined precision/recall/F1 use zero.

`artifacts/churn_model.joblib`, `metrics.json` and `feature_selection.json` are
ignored convenience mirrors of a versioned immutable bundle in
`artifacts/runs/run-<id>/`. Each bundle has a checksum completion record. Atomic
`artifacts/current.json` publication selects the coherent bundle; inference reads
that manifest, checks all three hashes/metadata and loads the full fitted
pipeline. Interrupted pending files/mirrors do not replace the previous committed
bundle. Existing runs remain preserved. Missing/incompatible artifacts fail
explicitly. Only load trusted artifacts produced locally: joblib is pickle-based,
and checksums are integrity checks, not authentication of an untrusted file.

The supplied Gold subset has only two observed dates. Its averages use global
observed-date coverage, and recency 30 for no history is ambiguous with actual
30-day recency. Random customer holdout results on this synthetic subset are
integration evidence, not full-data, temporal or production model quality.
Full-source ingestion, full-data Gold and full-dataset training remain NOT TESTED.
Exact executed results and resource observations belong in docs/validation.md.

## Phase 5: local Airflow orchestration

Run Airflow 3.2.2 on a trusted Linux host or from Bash in WSL2 with Docker
Desktop integration. Use a local Docker Unix socket context and a worktree on
the Linux filesystem. Airflow's LocalExecutor invokes the host Docker Compose
CLI using the checkout containing the DAGs. The scheduler and both DAGs share
one task slot and a filesystem lock held for the complete workflow.

| DAG | Schedule | Steps within its Airflow task |
| --- | --- | --- |
| `telco_batch_pipeline` | Daily at 00:00 UTC, initially paused, no catch-up | Preflight → Spark `--load` → dbt build → dbt test → Gold check |
| `telco_ml_training_pipeline` | Manual only, initially paused | Preflight → Gold check → ML training and verified publication |

Each command gets a fresh preflight. The batch processes the dataset in
`data/source/`, independent of Airflow's logical date. Failures stop the
sequence. Rerun intentionally after reviewing the logs and retained outputs.
The workflows have zero automatic retries. A failed ML candidate before
publication leaves the existing active-model pointer in place. Manual ML checks
the schema and contents of the available Gold snapshot. It can accept an older
snapshot or one that has not passed the most recent batch reconciliation.

### Set up the local control plane

From the checkout root with Python 3.12, set up a separate Airflow environment.
The existing project environment and dependency lock are independent.

```bash
python3.12 -m venv .venv-airflow
source .venv-airflow/bin/activate
python -m pip install -r requirements-airflow.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt
```

Set the data database credentials as described in the PostgreSQL setup above.
Build missing workload images in advance, one at a time, while Airflow is
stopped. The commands below build images without starting their workloads.

```bash
docker compose -f docker-compose.yml -f docker-compose.batch.yml --profile batch build batch
docker compose -f docker-compose.yml -f docker-compose.dbt.yml --profile gold build dbt
docker compose -f docker-compose.yml -f docker-compose.ml.yml --profile ml build ml
```

Use the existing healthy data PostgreSQL service for the intended checkout and
verify the inputs before unpausing. Start a separate metadata service, with its
own volume, using only the Airflow Compose file. Set
`AIRFLOW_METADATA_PASSWORD` and `AIRFLOW__API_AUTH__JWT_SECRET` to private
values in every Airflow shell. Use a stable, randomly generated JWT secret
across the processes. Set `AIRFLOW_METADATA_PORT` in those same shells if
loopback port 5434 is occupied.

```bash
source scripts/airflow_env.sh
docker compose -f docker-compose.airflow.yml up -d --wait airflow-metadata
airflow db migrate
```

In three Bash terminals, activate `.venv-airflow`, export the same secrets, and
source `scripts/airflow_env.sh`. Run one foreground command per terminal.

```bash
airflow api-server
airflow dag-processor
airflow scheduler
```

Open the UI at `http://127.0.0.1:8080`. The generated local `admin` password
is stored under `runtime/airflow/simple_auth_manager_passwords.json.generated`.
Keep the UI local and the Airflow environment private. Leave the batch paused
until ready for it to run. Unpausing can make the current daily run eligible
immediately. To train explicitly, unpause the manual DAG and trigger it in the UI
or run `airflow dags trigger telco_ml_training_pipeline`. Unpausing the ML DAG
alone does not schedule training. Stop the Airflow processes before stopping
metadata with `docker compose -f docker-compose.airflow.yml stop airflow-metadata`.

### Operating limits

- Use one scheduler and avoid running the existing direct Spark, dbt, and ML
  commands alongside it. Those commands and other checkouts are outside the
  Airflow lock.
- A run requires at least 2 GiB free in Linux or WSL, 1.5 GiB free in Windows
  when using WSL, and a Docker engine configured with at least 2.5 GiB total.
  WSL needs PowerShell interop for the Windows memory check. These are
  admission checks. Available memory can drop after a job starts.
- Spark, dbt, and ML remain capped at 1536, 512, and 768 MiB respectively. The
  data DB runs at 384 MiB and caps connections at 30. Preflight requires eight
  free non-reserved data DB slots. Metadata is capped at 256 MiB and 25
  connections, with small per-process Airflow connection pools. Airflow's host
  processes use host memory outside the Docker memory caps.
- Subprocess limits are 45 minutes for Spark, 15 for dbt build, 10 for dbt test,
  5 for Gold check, and 30 for training. These limits do not establish that
  the whole stack fits on an 8 GB Windows host. Keep the batch paused until
  WSL interop and memory headroom are confirmed on that host.

### Docker launch timeout

`TELCO_DOCKER_LAUNCH_TIMEOUT_SECONDS` sets the container-launch budget (default
60 seconds; integer range 1–300). Ordinary Docker metadata queries retain their
20-second default. Launch and workload execution share the existing overall
stage deadline: slow launch reduces the time remaining for execution.

A client launch timeout does not cancel a daemon-side create. The launcher
performs at most ten seconds of read-only reconciliation, further limited by
the remaining stage budget. It verifies engine identity, exact container name,
Compose project and launch token and logs a discovered owned container ID.
It never executes, removes, reuses or retries an uncertain launch. Absence during
reconciliation is inconclusive; the lease remains and blocks subsequent runs.
Recovery requires quiescent launch clients and the ownership checks below.
Cleanup of confirmed workloads uses a separate removal budget:
`TELCO_DOCKER_REMOVAL_TIMEOUT_SECONDS` defaults to 120 seconds and accepts
integers from 1–600, allowing slow rootless Docker VFS removal. Invalid values
fail before launch. Metadata queries keep their 20-second default and cleanup
does not consume or extend the workload execution deadline. Killing a confirmed
running container has a separate 20-second limit.

A removal client timeout starts at most ten seconds of read-only reconciliation
with queries capped at two seconds. No second removal is issued. Cleanup checks
the exact container ID, reserved name, Compose project, engine, launch token and
matching lease. Both the exact ID and reserved name must be absent before the
lease can be cleared; changed or uncertain ownership retains the lease. A cleanup
failure is logged and attached as a note to an existing workload exception,
which remains the task's primary failure.

### Cancellation and orphan recovery

The launcher records ownership in `$AIRFLOW_HOME/telco-workload-owner.json`
before Docker creation. It starts an idle, labeled container, verifies its ID,
and then runs the workload inside it. An independent container lifetime is
set to the stage timeout plus 30 seconds. For confirmed launches, cancellation,
workload timeout and normal exit run cleanup that verifies the Docker engine,
Compose project, label, matching lease and container ID, terminates the container,
and verifies its removal before
clearing the ownership record. Unconfirmed launches retain their lease without
automatic container removal.
Cancellation does not undo a model that was already published.

If Docker refuses cleanup, the launch outcome is uncertain, or Airflow is
killed abruptly, the ownership record blocks later runs. For a hard kill or
a Docker outage the container can continue until recovery or its lifetime
limit. The failure is logged when the task process can report it.

1. Pause both DAGs. Stop the scheduler and verify the old task and its Docker
   launch clients have exited. Use the same Docker context and Airflow home.
2. Activate the Airflow environment and source `scripts/airflow_env.sh`. Run:

   ```bash
   PYTHONPATH=dags python -m telco_airflow.runner --confirm-launcher-quiesced
   ```

3. The recovery command takes the same lock and clears ownership only after
   verifying the reserved container is absent or removing the verified, stopped
   owner without force. A running container is refused by recovery; wait for its
   independent lifetime to expire and inspect it again.
   If the engine or label does not match, or the record is unreadable, leave it
   in place and investigate the Docker context and container ownership. A
   reserved-name container without a record also blocks admission and requires
   manual ownership verification.
4. Restart the scheduler and review the interrupted run before retrying.

See [validation results](docs/validation.md#phase-5-validation)
for the isolated Airflow and Docker smoke test and remaining limits.

## Phase 6 | Local Kafka ingestion

The host-side producer validates a bounded JSON Lines file and publishes one
event at a time. The host-side consumer validates each record and commits its
Kafka offset after PostgreSQL commits the corresponding `raw.live_events` write.
The customer must already exist in `raw.customers`. Batch continues to own
`raw.customers` and `raw.daily_activity`, and dbt builds Gold from those
historical tables.

| JSON field | Live contract |
| --- | --- |
| `event_id` | Stable, case-sensitive string, 1–128 characters. Use the same ID for retries and replay. The Kafka key is its UTF-8 encoding. |
| `customer_id` | Positive integer in the PostgreSQL bigint range, with an existing customer row. |
| `event_type` | `usage`, `support`, or `late_payment`. |
| `usage_minutes`, `data_gb` | Finite JSON numbers between 0 and 1e300, inclusive. |
| `created_at` | ISO 8601 timestamp with seconds and an explicit offset or `Z`, optionally with 1–6 fractional digits. Normalized to UTC. |
| `support_call`, `late_payment` | Optional integer flags derived from `event_type`. Supplied flags must match. |

Values are UTF-8 JSON objects of at most 4 KiB. Unknown and duplicate fields
are rejected. Measures are checked as exact integers or decimals before conversion
to PostgreSQL double precision. Negative values are rejected even if their
floating-point representation would round to zero. Accepted values can round to
double precision, including sufficiently small positive values rounding to zero.
Historical CSVs contain date-only `activity_date` and separate
flags. This producer takes live JSON Lines and requires a real event timestamp.

From Linux/WSL, prepare `.env` using `.env.example` and an existing or local
PostgreSQL password. Export the settings for the Python commands. Keep
`KAFKA_BOOTSTRAP_SERVERS` aligned with `KAFKA_PORT` when overriding the port.
Use only trusted local development environments with this plaintext broker.

```bash
set -a
. ./.env
set +a

uv sync --locked --group streaming
docker compose -f docker-compose.yml -f docker-compose.streaming.yml --profile streaming up -d --wait postgres kafka
docker compose -f docker-compose.yml -f docker-compose.streaming.yml --profile streaming run --rm kafka-topics
```

For a synthetic run, choose an isolated Compose project by adding
`-p telco-phase6-demo` to the Compose commands, and pick unused host ports
before starting it. Seed customer 1 in the isolated PostgreSQL database.

```bash
docker compose -p telco-phase6-demo exec -T postgres \
  psql -U "${POSTGRES_USER:-telco}" -d "${POSTGRES_DB:-telco}" -v ON_ERROR_STOP=1 \
  -c "INSERT INTO raw.customers VALUES (1, 35, 'Cairo', 'Basic', 'Monthly', 12, 200, 1, 0) ON CONFLICT DO NOTHING"
```

Put one line like this in `runtime/live-events.jsonl`.

```json
{"event_id":"demo-001","customer_id":1,"event_type":"usage","usage_minutes":3.5,"data_gb":0.2,"created_at":"2026-11-09T12:00:00Z"}
```

```bash
uv run --locked --group streaming python -m kafka_demo produce runtime/live-events.jsonl --max-events 1
uv run --locked --group streaming python -m kafka_demo consume --from-earliest --max-events 1 --idle-timeout 15
```

A fresh consumer group requires an explicit bounded `--from-earliest` run to
start at the oldest retained record. For subsequent runs, omit that flag to
resume from the group's committed offset and fail if it is missing or out of
range. An idle timeout can exit successfully with zero acknowledgements, so
check the reported count. For an intentional replay, choose a separate
`KAFKA_GROUP_ID` and an explicit limit. `--from-earliest` applies only when
Kafka has no usable group offset. Stop the consumer with Ctrl+C and stop the
broker with the same Compose file and profile options using `stop kafka`.
The named volumes persist across stops.

Delivery is **at least once** within Kafka retention and the lifetime of the
local broker data. Identical IDs with identical normalized values are
acknowledged as duplicates. Timezone-aware timestamps are compared as UTC
instants, including during a daylight-saving overlap. Persisted measures are
compared as PostgreSQL double-precision values. Using an existing ID with different values stops
processing. Transient PostgreSQL failures get up to three attempts, with 250 ms
and 500 ms backoffs and fresh connections. A failed or uncertain Kafka commit
ends the run. On restart PostgreSQL safely absorbs any replay of the durable row.
SIGINT and SIGTERM stop new work and allow the in-flight durable write to be
acknowledged.

A malformed record, key mismatch, conflicting ID, or permanent database error
halts the consumer at the reported topic, partition, and offset. This blocks later
records in the partition and preserves the group position. Fix recoverable data
dependencies, such as a missing customer, and restart the same group. For
unrecoverable input, investigate and retain the record for audit. If an operator
chooses to bypass it, stop the group, verify its position, and explicitly advance
only the affected partition to the next offset. The bypass drops that record
from this group's ingestion. There is no automatic skip or dead-letter topic.

The optional Kafka 3.9.1 KRaft broker uses a 256 MiB JVM heap, a 768 MiB
container limit and one CPU. The topic initializer is one-shot with a 256 MiB
container limit, and the existing PostgreSQL limit is 384 MiB. The development
topic has one partition, replication factor one, and seven-day / 64 MiB
per-partition retention targets. Retention operates at segment boundaries. Each
producer run sends at most 1,000 records and waits for each broker acknowledgement.
If a later line fails, previously acknowledged lines remain in Kafka.
Consumer fetch and prefetch sizes are limited, and the consumer handles one
record and one database transaction at a time. Run the streaming profile
separately from resource-heavy Spark or ML jobs on the 8 GB host.

GitHub Actions installs the locked streaming group for Python unit tests,
runs repository-wide Ruff and Black, and validates base and streaming Compose
configuration. Airflow retains a separate Python environment. Live
Kafka/PostgreSQL and dbt isolation checks are manual, using synthetic inputs
and an isolated Compose project. See [validation results](docs/validation.md).

## Phase 6.5 | Spark Structured Streaming

Assignment 05 V2's live path is Kafka `telco.activity.raw` → Spark Structured
Streaming → PostgreSQL `raw.live_events`. Spark reads Kafka offsets and calls a
Python `foreachBatch` sink. The sink validates the binary key and JSON with the
live contract above, derives the two flags and commits the micro-batch in one
PostgreSQL transaction. Use the Phase 6 producer to publish to the assignment
topic. The Phase 6 Python consumer remains a standalone diagnostic with its own
Kafka consumer-group offsets.

The container runs Python 3.11, OpenJDK 17, PySpark 3.5.3 and Spark's
`spark-sql-kafka-0-10_2.12:3.5.3` connector (Scala 2.12, Kafka client 3.4.1)
against the Kafka 3.9.1 broker. The image build resolves connector jars
from Maven Central so the running container needs access only to Kafka and
PostgreSQL.

From Linux/WSL, load the settings as in Phase 6 and use the same Compose project
throughout. For a synthetic exercise use a dedicated project and unused host
ports. Ensure the event's customer exists in `raw.customers` before publishing.

```bash
compose_live() {
  docker compose -f docker-compose.yml -f docker-compose.streaming.yml "$@"
}
compose_live --profile streaming up -d --wait postgres kafka
KAFKA_TOPIC=telco.activity.raw compose_live --profile streaming run --rm kafka-topics
```

If the PostgreSQL volume predates Phase 6 and lacks `raw.live_events`, apply
the idempotent schema before running Spark.

```bash
compose_live exec -T postgres psql -v ON_ERROR_STOP=1 \
  -U "${POSTGRES_USER:-telco}" -d "${POSTGRES_DB:-telco}" < infra/init.sql
```

```bash
KAFKA_TOPIC=telco.activity.raw uv run --locked --group streaming \
  python -m kafka_demo produce runtime/live-events.jsonl --max-events 1
compose_live --profile streaming run --rm --build spark-streaming
```

The default run drains the Kafka offsets available when the query starts, then
exits. It uses the durable `spark_streaming_checkpoint` volume at
`/checkpoints/telco-activity-raw`. Rerun the same command to resume. To follow
new records, start a single foreground query explicitly.

```bash
compose_live --profile streaming run --rm --name telco-spark-live spark-streaming \
  python -m spark.streaming_processor --checkpoint /checkpoints/telco-activity-raw --follow
# From another terminal, or use Ctrl+C in the foreground.
docker stop -t 30 telco-spark-live
compose_live --profile streaming stop kafka postgres
```

SIGINT and SIGTERM request query shutdown. Spark waits up to 20 seconds to
stop the query, and Compose allows 30 seconds before forcing termination.

Keep one writer per checkpoint. Use the same broker/topic, PostgreSQL data and
checkpoint together on restart. New checkpoints start at the earliest retained
offset. Existing checkpoints track Spark completion independently of Kafka
consumer-group commits. A failed PostgreSQL transaction fails the query.
Spark may have written the planned offsets, but it records batch completion
only after the sink succeeds. If PostgreSQL commits and Spark stops before
recording completion, the batch can replay. PostgreSQL's primary key and
typed payload comparison absorb identical replays and reject conflicting IDs.
This provides replay-safe inserts within the retained Kafka and database history.
There is no distributed transaction between Kafka, Spark and PostgreSQL.

Malformed, conflicting or foreign-key-invalid events stop the query and roll
back the uncommitted micro-batch. Check the logged topic, partition and offset.
Restore missing customers or database availability, then restart with the same
checkpoint. An immutable poison record needs explicit operator recovery. Preserve
the checkpoint and record for investigation. Re-publishing a corrected event
alone leaves the original poison record in the replay range. The query has no
automatic skip or dead-letter sink. Kafka retention can remove offsets needed
for recovery, in which case Spark is configured to fail on detected data loss.

On the 8 GB Windows host, run the live stack separately from Spark batch and
ML training. Spark uses `local[1]`, a 512 MiB JVM heap, one shuffle partition,
one CPU and a 1.5 GiB container limit. Kafka intake targets 100 offsets per
trigger on the local single-partition topic. Follow mode checks on a 10-second
trigger. Kafka and PostgreSQL add 768 MiB and 384 MiB container caps,
respectively. Stop services without removing volumes. Historical raw tables,
dbt Gold and `serving.predictions` are outside the live write path.

See [Phase 6.5 validation](docs/validation.md#phase-65-spark-structured-streaming).

## Phase 7A | Manual hybrid scoring

Use an existing PostgreSQL database with historical raw data, dbt Gold
`analytics.customer_churn_features`, and validated `raw.live_events`. Use the
trusted artifact directory that contains the existing `current.json` and its
immutable `runs/` bundle. The worker loads that bundle through `ModelService`
on every invocation.

With the `ml` dependency group installed and the `POSTGRES_*` settings exported:

```sh
uv run --locked --group ml python -m workers.scoring_worker \
  --artifact-dir /path/to/artifacts --customer-id 123 --customer-id 456
```

Supply 1–100 IDs per invocation. Repeated IDs collapse to one score. The worker
uses a single PostgreSQL cutoff and the 30 UTC calendar dates ending on its date,
including eligible live events on the cutoff date through the cutoff instant.
Gold owns every date through its historical snapshot. Later committed live
events can contribute on a subsequent run while their event time is eligible.
Usage and data averages divide retained historical plus live totals by distinct
observed dates across both sources. Support and late payments sum over the same
window. Recency uses the most recent eligible live or historical activity, with
30 as the fallback for customers with neither. See [the merge decisions](docs/decisions.md#phase-7a-hybrid-scoring).

The worker writes one latest row per customer in `serving.predictions` and
prints the batch's model version, Gold snapshot, timestamp, and customer count.
Any requested customer or input failure rolls back the batch. A concurrent
worker returns a retryable busy message. Runs are manual and finish after one
batch. See [verification and limits](docs/validation.md#phase-7a-hybrid-scoring-validation).

## Phase 7B FastAPI serving

Use Python 3.11.18. Runtime dependencies explicitly include FastAPI, Pydantic 2,
Uvicorn, psycopg and the existing pinned ML inference libraries. The optional
`ml` and `streaming` groups remain available; Foundation CI's existing locked
command installs all API test dependencies through the default dev group.

```bash
uv sync --locked --python 3.11.18 --group ml --group streaming
# Export POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER and
# POSTGRES_PASSWORD for your initialized local database. Python does not load .env.
# Optional: export MODEL_ARTIFACT_DIR=/absolute/path/to/trusted/artifacts
uv run --locked python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

Uvicorn also defaults to loopback. Keep this explicit binding; there is no API
Compose service or public port mapping. This local assignment API has no
authentication, TLS, rate limiting or production admission controls. Do not expose
it publicly. Use a database role with only schema USAGE and table SELECT for the
API. The database connection additionally enforces read-only transactions,
three-second connection/statement timeouts and a one-second lock timeout.
Credentials belong in environment variables and must never be committed.

The trusted artifact directory must contain the existing publisher's `current.json`,
immutable `runs/run-*/completed.json`, model, metrics and feature-selection files
with matching SHA-256 digests. The fitted bundle must satisfy `ModelService`'s
feature/class/version/threshold contract, including scikit-learn 1.7.2. Never use
an untrusted joblib/pickle file: checksums detect corruption, not malicious authors.
The API starts even with unavailable dependencies and returns safe 503 responses.
It never trains or publishes artifacts. It checks active bundle integrity on each
prediction and health check, reuses the loaded service for an unchanged manifest,
and reloads on publication. A broken new publication fails closed without serving
the cached old model. Each in-flight request pins the service it resolved.

- `GET /health`: readiness, not merely process liveness. Returns HTTP 200 with
  `{"status":"ready","model":"ready","database":"ready"}` only after verified
  model loading and a bounded SELECT of the required prediction columns. Otherwise
  returns HTTP 503 with `status: "unavailable"` and each dependency's status.
  It needs access to `serving.predictions` initialized by `infra/init.sql`, even
  when the table is empty. It does not require Gold, Kafka, Spark or Airflow.
- `POST /predict`: requires exactly the 12 fields below. Unknown fields (including
  customer ID, snapshot and label), missing fields, strings for numbers, booleans,
  nulls, non-finite numbers, negatives, fractional count values and unknown
  categories return HTTP 422. Integral floats such as `35.0` are accepted, matching
  the shared ML validator. Numeric domain bounds and categories come from that
  validator; no new demographic or training-data bounds are imposed. Inference
  restores shared feature order and numeric representation. Prediction uses the
  artifact threshold; risk uses Low <0.30, Medium <0.70, High otherwise.
  Unavailable/incompatible artifacts or inference failures return HTTP 503 with
  `{"detail":"Model inference unavailable"}`. This endpoint needs no database
  and never stores predictions; the hybrid worker owns stored updates.
- `GET /predictions/recent?limit=20`: returns a JSON array of at most `limit`
  stored rows, newest `updated_at` first, then `customer_id` ascending for ties.
  Limit must be 1–100 (default 20), otherwise HTTP 422. An empty table returns `[]`.
  SQL is parameterized and read only. Timestamps are timezone aware. Database
  errors return HTTP 503 with `{"detail":"Prediction storage unavailable"}`.
  This endpoint needs no model and never scores customers. Each call observes
  the current table; no cross-call snapshot/pagination guarantee is provided.

```bash
curl -sS http://127.0.0.1:8000/health
curl -sS http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"region":"Cairo","plan_type":"Basic","contract_type":"Monthly","age":35,"tenure_months":12,"monthly_fee":200,"autopay":1,"avg_daily_minutes":10,"avg_daily_data_gb":2,"support_calls_30d":2,"late_payments_30d":0,"days_since_last_activity":1}'
curl -sS 'http://127.0.0.1:8000/predictions/recent?limit=2'
uv run --locked --group ml --group streaming python -m pytest -q tests/test_api.py
```

Illustrative prediction response (the synthetic inference fixture returns 0.7;
this is not a measured production-model result):

```json
{"prediction":1,"churn_probability":0.7,"risk_level":"High"}
```

Illustrative stored row array:

```json
[{"customer_id":1,"churn_probability":0.7,"risk_level":"High","model_version":"stored-v1","updated_at":"2026-01-01T00:00:00Z"}]
```

Interactive OpenAPI docs are local at `http://127.0.0.1:8000/docs`. Health checks
hash the trusted bundle's three files and query PostgreSQL; avoid high-frequency
polling. File hashing and local deserialization have no hard request deadline.
Use one Uvicorn worker locally; additional workers each retain their own model.
Prediction calls serialize per process across app caches and model generations so
native thread limits restore safely, including on inference failure. Cache lookup
finishes before the inference lock is acquired; health and database reads do not
acquire that lock. Concurrent predictions queue without a separate lock-wait
timeout; this local runtime favors bounded native parallelism over throughput.
The original verified fitted artifact, instructor PDF and supplied datasets were
absent during Phase 7B. Synthetic fixtures verify the serving contracts, not
production bundle compatibility, calibration, performance or full end-to-end flow.
See the Phase 7B section of [validation](docs/validation.md) for evidence.

## Phase 7C: local Streamlit dashboard

From the repository root, install the locked Python 3.11 environment:

```bash
uv sync --locked --group streaming --group ml
# Terminal 1: export your existing PostgreSQL settings and trusted
# MODEL_ARTIFACT_DIR as described in Phase 7B; do not put secrets in commands.
uv run --locked python -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
# Terminal 2, also at repository root:
uv run --locked python -m streamlit run ui/streamlit_app.py
```

Open `http://127.0.0.1:8501`. The tracked Streamlit configuration binds loopback,
disables file watching, run-on-save and usage telemetry, and uses headless mode.
No Docker UI service or public hosting is added. Stop each foreground process
with Ctrl+C. Existing Airflow constraints and CI environments are unchanged.

The API base URL defaults to `http://127.0.0.1:8000`. Override it before starting
Streamlit with `export TELCO_API_BASE_URL=http://127.0.0.1:8001` (PowerShell:
`$env:TELCO_API_BASE_URL = 'http://127.0.0.1:8001'`). Use an HTTP(S) origin without
credentials, query strings or paths. The dashboard does not display this URL.
HTTPX ignores proxy environment settings, follows no redirects and uses a
2-second connection timeout and 5-second read/write/pool timeouts. These bound
individual network operations, not an absolute end-to-end deadline.

The sidebar calls `GET /health` and distinguishes ready, reachable with unavailable
dependencies, unreachable, timeout and invalid readiness responses. Stored results
and manual inference remain usable independently of overall readiness. Refresh
reloads readiness and `GET /predictions/recent?limit=100`; no polling or cached
history is used. Metrics and risk breakdown describe only those latest rows,
not the full customer population. The table shows customer ID, probability,
risk, model version and the timezone-bearing update timestamp. There is one
current worker row per customer, not a historical series. Empty storage shows
an explicit message; no sample rows are substituted.

The form contains exactly the established twelve features. Categories mirror the
repository validator and SQL constraints; numeric widgets require nonnegative
values, whole counts and binary autopay. A local helper checks finite values and
the exact feature set before `POST /predict`; FastAPI remains authoritative.
The result shows prediction, probability and textual risk. Manual predictions
are on-demand and are **not saved to PostgreSQL**. Results describe the submitted
form and disappear on the next unrelated rerun. The dashboard neither loads a
model nor connects directly to a database. There is no training or publishing.

422 responses ask users to review inputs; 503 responses identify unavailable
dependencies. Transport failures and malformed JSON/schema responses produce
fixed messages, without server error bodies, credentials or stack traces. UI
request failures are isolated so they do not crash the remaining dashboard.
These local services have no authentication, TLS or rate limits; keep them on
loopback and do not expose them through internet tunnels or public deployment.

Run `uv run --locked --group streaming --group ml python -m pytest -q tests/test_ui.py`
for the dashboard tests. See [validation](docs/validation.md) for actual counts,
fixture scope and missing real-model, database and end-to-end verification.

## Final acceptance runbook (Phase 9B.2; not executed here)

Restore the original PDF/ZIP through the approved private course channel and
verify `docs/source-manifest.json`. Restore the trusted model bundle privately,
including `current.json`, its immutable run directory and completion manifest.
These inputs and fitted binaries are intentionally absent from Git. Never load
an untrusted pickle. A small key-consistent development subset is permitted;
label every output as subset/synthetic or original-data evidence.

Use an isolated checkout and unique Compose project/unused ports for evidence.
Budget 8 GiB RAM and two CPUs, run workloads sequentially, and preserve all old
volumes and checkpoints. Export the PostgreSQL settings from a private environment
file for host commands; Compose reads `.env` but Python does not. Set
`KAFKA_TOPIC=telco.activity.raw`, `KAFKA_BOOTSTRAP_SERVERS`, and a separate
`MODEL_ARTIFACT_DIR` for fixture inference. Existing `.env` files may contain the
old topic: explicitly override it. Do not migrate or delete an existing topic.

### A: historical CSV to model and API

1. Prepare key-consistent CSVs in `data/source` (at least four customers per
   class for training); install `uv sync --locked --group ml --group streaming`.
2. Build the batch, dbt and ML images using the commands above. Start only
   PostgreSQL: `docker compose up -d --wait postgres`.
3. Run the Phase 2 batch command with `--load`; omit `--expect-supplied` for a
   development subset. It preserves Bronze and publishes real Spark Silver.
4. Run `dbt build --profiles-dir .` through the documented dbt overlay. Query
   `raw.customers`, `raw.daily_activity` and
   `analytics.customer_churn_features`: Gold count must equal profile count,
   customer IDs must be unique, and all dbt tests must pass. Repeat the batch:
   inserted counts must be zero. Repeat dbt: sorted Gold values must agree.
5. For a newly fitted development model only, run the documented ML overlay
   command `python -m ml.train`. Preserve existing artifacts in another checkout;
   never use this command to replace the recovered original bundle. Verify
   model, metrics, selection and completion hashes in the new immutable run.
6. Start FastAPI using the Phase 7B command and the intended artifact directory.
   Capture `/health`, `/predict` with exactly twelve valid features, and model
   version/hash. Compare API inference with ModelService on the same record.
   Report measured values only. A training command is a future acceptance step,
   not authorization to retrain the original model.

### B: event to stored prediction and dashboard

1. Start PostgreSQL/Kafka using the Phase 6.5 commands. Run
   `uv run --locked --group streaming python -m kafka_demo.setup_topics`.
   Setup accepts an existing one-partition/one-replica topic and rejects an
   incompatible topology; it never changes existing topic data or configuration.
2. Choose an existing Gold/raw customer ID. Create one JSONL event using the
   documented live schema, a unique event ID and an explicit UTC timestamp.
   Its date must follow the Gold snapshot, fall within the current 30-day UTC
   scoring window, and not be in the future. Gold itself must be in that window.
3. Publish with `uv run --locked --group streaming python -m kafka_demo.producer
   runtime/live-events.jsonl --max-events 1` (put the command on one shell line).
   This uses the existing schema validation, event-ID key and broker acknowledgement.
4. Run the Phase 6.5 bounded Spark command. Query `raw.live_events` by event ID:
   exactly one matching row must exist. Replay the identical event, restart Spark
   with the same checkpoint, and assert the row count remains one.
5. Run `python -m workers.scoring_worker --artifact-dir "$MODEL_ARTIFACT_DIR"
   --customer-id ID` in the locked environment (one shell line, replacing ID).
   Query `serving.predictions`: exactly one row for that customer, probability
   between zero and one, correct risk band and intended model version. Re-run:
   one latest row remains. Capture the eligible event and feature provenance.
6. Start FastAPI and Streamlit using Phase 7C instructions. Check health, recent
   predictions and the displayed stored row; capture the twelve-input form and
   one measured manual prediction. Manual API predictions do not write storage.

Capture both successful Airflow DAG runs separately using Phase 5 setup and the
same isolated development inputs. Do not describe mocked orchestration tests as
successful DAG execution. See `evidence/README.md` for the capture checklist.
Stop foreground API/UI/Airflow processes with Ctrl+C, then use the same Compose
project/files to `stop` Kafka, data PostgreSQL and metadata PostgreSQL. Never use
`down -v`, remove checkpoints or reset broker offsets to prepare evidence.

The required Kafka files are functional module entry points; the original
`python -m kafka_demo produce/consume` interface remains available. Dedicated
`Dockerfile.batch`, `.dbt`, `.ml` and `.streaming` remain the meaningful build
mapping. The root Dockerfile builds FastAPI; see the executable acceptance
section for its build and runtime mapping.

GitHub CI has run: the verified Phase 7C baseline run is
https://github.com/Ibraheim11/telco-hybrid-platform/actions/runs/45457670971
with successful Foundation and Airflow jobs. It does not prove either complete
acceptance flow. Phase 9B.1 changes require new CI after future Git authorization.

### Executable acceptance commands and pending prerequisites

The following commands are a Phase 9B.2 procedure, not newly executed integration
results. Prerequisites: a separate disposable checkout containing valid
key-consistent CSV fixtures in `data/source` (at least four customers per class),
a recent historical snapshot strictly before today's UTC date, and a private
`.env` containing real database credentials. No fixture generator is provided.
Do not run this against the recovered original artifact directory. The default
ML overlay writes this checkout's `artifacts`; use the disposable checkout only.

Run from that checkout in Bash. Choose unused ports and a unique project name.

```bash
set -a; . ./.env; set +a
export COMPOSE_PROJECT_NAME=telco-9b2-example
export POSTGRES_PORT=15433 KAFKA_PORT=19092
export POSTGRES_HOST=127.0.0.1 KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092
export KAFKA_TOPIC=telco.activity.raw
export MODEL_ARTIFACT_DIR="$PWD/artifacts"
uv sync --locked --group streaming --group ml
batch() { docker compose -f docker-compose.yml -f docker-compose.batch.yml "$@"; }
gold() { docker compose -f docker-compose.yml -f docker-compose.dbt.yml "$@"; }
model() { docker compose -f docker-compose.yml -f docker-compose.ml.yml "$@"; }
live() { docker compose -f docker-compose.yml -f docker-compose.streaming.yml "$@"; }
sql() { docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"; }
mkdir -p runtime/acceptance
batch build batch
gold build dbt
model build ml
docker compose up -d --wait postgres
batch run --rm batch python -m spark.batch_etl --load | tee runtime/acceptance/batch.log
batch run --rm batch python -m spark.batch_etl --load | tee runtime/acceptance/batch-replay.log
gold run --rm dbt dbt build --profiles-dir . | tee runtime/acceptance/dbt.log
sql -c "SELECT count(*) AS customers FROM raw.customers; SELECT count(*) AS days FROM raw.daily_activity; SELECT count(*) AS gold FROM analytics.customer_churn_features;"
sql -c "DO \$\$ BEGIN IF (SELECT count(*) FROM raw.customers)=0 OR (SELECT count(*) FROM raw.daily_activity)=0 OR (SELECT count(*) FROM analytics.customer_churn_features)<>(SELECT count(*) FROM raw.customers) THEN RAISE EXCEPTION 'historical counts invalid'; END IF; END \$\$;"
# Future synthetic/subset training only, after Phase 9B.2 authorization:
model run --rm ml python -m ml.train | tee runtime/acceptance/model.log
sha256sum artifacts/runs/*/churn_model.joblib > runtime/acceptance/model-hashes.txt
live --profile streaming up -d --wait postgres kafka
uv run --locked --group streaming python -m kafka_demo.setup_topics
```

Batch replay must report zero inserted rows. dbt must pass all tests. Capture
Gold fingerprints before/after rebuilding to prove repeatability. For the live
flow choose an existing customer automatically; reject a snapshot that cannot
contribute to today's hybrid window before publishing the event:

```bash
sql -c "DO \$\$ BEGIN IF (SELECT max(snapshot_date) FROM analytics.customer_churn_features) NOT BETWEEN (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date-29 AND (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date-1 THEN RAISE EXCEPTION 'fixture snapshot must precede today within scoring window'; END IF; END \$\$;"
sql -At -c "SELECT json_build_object('event_id','phase9b2-event-001','customer_id',min(customer_id),'event_type','usage','usage_minutes',3.5,'data_gb',0.2,'created_at',to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')) FROM raw.customers" > runtime/acceptance/event.jsonl
uv run --locked --group streaming python -m kafka_demo.producer runtime/acceptance/event.jsonl --max-events 1
live run --rm --build spark-streaming
uv run --locked --group streaming python -m kafka_demo.producer runtime/acceptance/event.jsonl --max-events 1
live run --rm spark-streaming
sql -c "DO \$\$ BEGIN IF (SELECT count(*) FROM raw.live_events WHERE event_id='phase9b2-event-001')<>1 THEN RAISE EXCEPTION 'replay assertion failed'; END IF; END \$\$;"
customer_id=$(sql -At -c 'SELECT min(customer_id) FROM raw.customers')
uv run --locked python -m workers.scoring_worker --artifact-dir "$MODEL_ARTIFACT_DIR" --customer-id "$customer_id" | tee runtime/acceptance/score.log
sql -c "SELECT * FROM serving.predictions WHERE customer_id=$customer_id" | tee runtime/acceptance/stored-score.txt
sql -c "DO \$\$ BEGIN IF (SELECT count(*) FROM serving.predictions WHERE customer_id=$customer_id AND churn_probability BETWEEN 0 AND 1 AND model_version<>'')<>1 THEN RAISE EXCEPTION 'stored score invalid'; END IF; END \$\$;"
uv run --locked python -m ml.check_gold --example runtime/acceptance/request.json
# Separate terminal, same environment:
uv run --locked python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# Another terminal, same environment:
uv run --locked python -m streamlit run ui/streamlit_app.py
# Evidence terminal:
curl --fail http://127.0.0.1:8000/health
curl --fail http://127.0.0.1:8000/predict -H 'Content-Type: application/json' --data-binary @runtime/acceptance/request.json
curl --fail 'http://127.0.0.1:8000/predictions/recent?limit=100'
```

Record the exact model version from `artifacts/current.json` and compare it with
stored scores. Repeat the worker command and verify one row remains. Review
outputs before copying sanitized evidence to `evidence/`; logs above are ignored
local artifacts, not claimed captures. Obtain both Airflow DAG screenshots using
the separate Phase 5 control-plane prerequisites; the direct commands above do
not prove DAG execution. Original-model inference requires the privately restored
bundle and must be labeled separately from this development training procedure.

`KAFKA_TOPIC` selects the same source throughout producer, setup and Spark.
Changing topics requires a separate uniquely named Spark checkpoint, for example
append `python -m spark.streaming_processor --checkpoint /checkpoints/topic-demo-unique`
to the `live run` command. Never reuse the old checkpoint for a different topic.
Do not reset or automatically migrate offsets. Keep the old broker, database and
checkpoint association intact.

After Ctrl+C stops foreground API/UI/Airflow processes:

```bash
live --profile streaming stop kafka postgres
# If the separate Airflow metadata service was started:
docker compose -f docker-compose.airflow.yml stop airflow-metadata
```

The root `Dockerfile` now builds the existing FastAPI inference service. Build
with `docker build -t telco-api .`; run with `docker run --rm -p
127.0.0.1:8000:8000 --env-file .env -e MODEL_ARTIFACT_DIR=/models -v
"$MODEL_ARTIFACT_DIR:/models:ro" telco-api` on one shell line. Supply a
container-reachable PostgreSQL host (host loopback is not container loopback).
The API can start without dependencies ready and returns 503 until configured.
Specialized Spark/Java, dbt and ML images retain their separate purposes and
Compose mappings; none are replaced by the root image.
