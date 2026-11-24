# Phase 1 validation - 2026-11-22

## Completed local checks

- Re-read all eight PDF page content streams and every starter text asset before
  implementing. ZIP CRC passed; original PDF/ZIP hashes match source-manifest.json.
  Visual PDF rendering was unavailable with installed tools.
- Full extraction preflight passed. Restored 19 original members under vendor and
  copied 13 source CSVs byte-for-byte. Repeat restore reports 0 files, no overwrites.
- uv 0.13.7 resolved uv.lock and installed 22 lightweight development packages into
  .venv using managed CPython 3.11.18. No runtime Python dependencies installed.
  `uv sync --locked` and `uv lock --check` passed.
- `uv run --locked python -m pytest`: 12 passed, including malicious path rejection,
  all-collision preflight, idempotent restoration, source hashes, structure,
  Compose limits and settings/secret handling.
- `uv run --locked python -m ruff check .` and
  `uv run --locked python -m black --check .`: passed.
- `uv run --locked python -m pre_commit validate-config`: passed. Git hooks were
  not installed. CI has been prepared but not executed on GitHub.
- `docker compose config --quiet`: passed with a process-local validation password;
  `docker compose config --services`: postgres only. The placeholder is not a
  database credential and is never saved as one.
- Git ignore checks passed for .env, .venv, original ZIP/PDF, vendor, source CSVs,
  generated model artifacts and streaming checkpoints. No remote exists.

## Environment limitations

Git's newly created .git directory is owned by the managed sandbox identity.
Windows denied an attempt to set only that directory's owner to the normal user.
Use the exact-path command-scoped safe.directory option documented in README;
no global Git configuration was altered.

Windows application control intermittently blocked console launchers and a Black
extension import. Standard Python module invocations subsequently passed. A
pre-existing system pytest temporary directory was inaccessible; the successful
run used PYTEST_DEBUG_TEMPROOT pointing to the project's ignored tmp directory.

Docker reports 3,998,908,416 bytes total memory (3.72 GiB). During image download,
Windows free physical memory was about 0.78 GiB. This supports staged future
service operation; it is not proof that the complete assignment fits concurrently.

## PostgreSQL runtime checks

- Started only postgres using `docker compose up -d --wait postgres`; healthy.
- Image validated: postgres:16.6-bookworm, now pinned in Compose to
  sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36.
- Reapplied init.sql successfully. Then reran its DDL inside verify.sql's populated
  fixture transaction, stripping only the outer BEGIN/COMMIT of init.sql. Existing
  fixtures survived; all primary/FK/check constraints and replay/upsert checks passed.
- Verification rejected duplicate customers, orphan daily rows, mismatched risk
  levels, NaN probabilities, inconsistent live flags and infinite usage.
- Fixtures rolled back. All four application tables contain 0 rows, as expected
  before ingestion. The analytics schema exists without a premature Gold relation.
- Observed database memory: 26.07 MiB after startup and 29.15 MiB during verification,
  within the 384 MiB hard limit. These are idle/foundation measurements, not load tests.
- Saved the generated database password to ignored .env without exposing it in logs.
  Reuse this .env with the existing volume; changing its password alone does not
  change an initialized PostgreSQL role's password.
- Stopped PostgreSQL after testing: Exited (0). Container, named volume and image
  remain intact. No later-phase services were launched; no resources were deleted.

The additional populated-schema rerun can be reproduced in PowerShell while the
database is running:

```powershell
$body = [regex]::Replace((Get-Content -Raw infra/init.sql), '(?m)^(BEGIN|COMMIT);\r?$', '')
$verify = (Get-Content -Raw infra/verify.sql).Replace('DO $$', ($body + [Environment]::NewLine + 'DO $$'))
$verify | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1'
```

# Phase 2 recovery and verification - 2026-11-23

Decision: **WARN**. Fixture and prepared-subset integration pass; full-data
Spark/PostgreSQL integration remains unexecuted because the existing memory gate
fails. No genuine remaining Spark failure was found, so implementation was retained.

## Recovery

Branch: feature/repository-foundation; HEAD: a171329. Existing Phase 2 tracked
changes and untracked implementation files were preserved. No commit, push,
merge, reset, clean, stash, pruning, source replacement or volume removal occurred.
The previous corrected run completed: 41 passed in 79.63 seconds, exit 0,
OOMKilled=false. Its original subset load inserted 200 customers and 201 daily
rows; its rerun inserted zero. All original logs remain under runtime/.
Docker Desktop was stopped at recovery; it was started, existing images and
containers inventoried, and only the existing PostgreSQL container restarted.

## Fresh checks actually executed

- Linux batch pytest: **41 passed, 0 skipped, 0 failed**, 76.17 seconds.
  Breakdown: dataset 19, foundation 12, PostgreSQL ingestion 4, Spark 6
  (one Spark test also exercises PostgreSQL). This is one suite, not additive
  counts for separate Spark and PostgreSQL suites.
- Windows pytest: **31 passed, 10 skipped, 0 failed**, 1.36 seconds in the
  recorded run. Integration flags are absent on Windows; skips are not passes.
- Ruff check passed. Black check passed in Linux: 14 files unchanged.
  The initial Windows Black attempt was blocked by Application Control on a
  compiled extension; the existing Linux image supplied successful verification.
- uv lock --check --offline passed: 29 packages resolved. Base and batch-overlay
  Compose config --quiet passed. Git diff --check passed.
- Independent streaming subset validation and CSV group counting confirmed
  **200 profiles, 272 unique events, 201 customer-day groups**, zero errors.
  No expected counts were changed.
- Both fresh subset executions exited 0, took 20.52 seconds each, and reused
  identical Silver manifests and Parquet checksums. Each consumed 200 customer
  rows and 201 daily rows and inserted **0/0** because the prior load exists.
  Thus this recovery verified replay twice; the original first-load evidence
  remains in subset-first.log rather than being presented as a fresh insertion.
- All 13 full-source CSV and Bronze checksum pairs match source-validation.json,
  retaining the validated 120,000 profiles / 1,020,000 historical events.
  This checksum reconciliation is not a full-data Spark integration run.

## Database and resources

Before and after replay: raw.customers **200**, raw.daily_activity **201**,
raw.live_events **0**, serving.predictions **0**. SUM(event_count) = **272**.

Verified batch limits: 512 PIDs, 1 CPU, 1,610,612,736-byte memory and equal swap
limit. JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=1 -Xss512k. Spark uses local[1],
512 MiB driver, four shuffle partitions, dispatcher/client/server thread pools
of two, 16 MiB input partitions, no automatic broadcast, adaptive execution or UI.
Fresh integration container exited 0 with OOMKilled=false; sampled memory peak
569,481,625 bytes. Subset peaks: 346,973,798 / 344,037,785 bytes; neither run
triggered the existing low-memory abort. PostgreSQL used 42.34 MiB / 384 MiB
at the final sample. Samples are observations, not guaranteed absolute peaks.

Full-data gate: host available **927,215,616 bytes**, below required
**1,610,612,736 bytes**; WSL available **3,102,576,640 bytes**, above required
**2,147,483,648 bytes**. Full-data Spark/load and its rerun were **NOT RUN**.
Host total: 8,373,600,256 bytes; WSL/Docker total: 3,998,904,320 bytes.
WSL reports 1 GiB swap, unused at the final sample; batch gets no extra swap.

After verification PostgreSQL was stopped cleanly (exit 0) to release memory.
All four fresh check containers exited 0; the original failed container remains
for diagnosis. All images and the named postgres_data volume remain intact.
Docker Desktop remains running. No later-phase services were implemented.

## Evidence and reproduction

Fresh evidence (ignored local files; no credentials recorded):

- runtime/recovery-integration.log and recovery-integration-metrics.json
- runtime/recovery-subset-first.log / recovery-subset-rerun.log and their metrics
- runtime/recovery-subset-source-validation.json
- runtime/recovery-full-source-checksums.json
- runtime/recovery-full-run-gate.json and recovery-summary.json
- runtime/recovery-20261123-{startup,inventory,postgres,quality,black,db-before,final-state}.log

The original runtime/run_checked_fixed.py records exact Compose commands, polls
host memory, saves container memory samples, aborts below 300 MiB host available,
and permits full execution only above both existing memory thresholds. Recovery
executed the same collector with new recovery-* labels and gate filename in
memory, leaving the original script and evidence unchanged. To repeat, use new
unique labels/filenames; its exclusive-create writes intentionally reject reuse.
README documents the direct fixture and full-source commands. Start the existing
PostgreSQL container before replay; keep the existing .env and volume.

Remaining blocker: enough host memory to pass the unchanged full-data gate and
then execute full-data Spark publication, atomic raw load and idempotent rerun.
Do not infer full-data success from fixture/subset results. CI remains unexecuted.


## Full-data eligibility recheck - 2026-11-23T12:17:43.883386+00:00

Decision: **WARN**. Full-data batch integration and its idempotent rerun were
**NOT RUN** because the unchanged host memory gate failed. Available host RAM:
**1,385,336,832 bytes**; required: **1,610,612,736 bytes**.
WSL available RAM: **3,171,983,360 bytes**; required:
**2,147,483,648 bytes**. No thresholds or WSL settings changed.

Branch remains feature/repository-foundation at a171329; all existing tracked
and untracked Phase 2 changes remain. Docker batch image and PostgreSQL named
volume are present; PostgreSQL remains stopped with exit 0. The prior successful
integration container still reports exit 0, OOMKilled=false, 512 PIDs and
1,610,612,736-byte memory/swap limits. No containers were started in this recheck.
Prior runtime evidence files were inventoried with sizes and SHA-256 hashes in
`runtime/full-data-recheck-20261123T121744346947Z.json`.

No tests or database queries were rerun. The previously verified 41 passing
integration tests and database counts (200 customers, 201 daily rows representing
272 events) remain prior evidence, not new measurements. Full-data counts, Silver
reconciliation and database replay remain unverified pending sufficient memory.
No implementation, source data, Git history or Docker resources were changed.


## Phase 2 finalization - 2026-11-23

Decision: **WARN** overall; the finalization checks pass and the implementation is
ready for the authorized local Phase 2 commit. Full-data Spark/PostgreSQL
integration remains **NOT TESTED**; no full batch was invoked during finalization.
The latest full-gate check initially observed 1,816,584,192 bytes host available
and 3,247,579,136 bytes WSL available, meeting the unchanged thresholds at that
instant. This eligibility measurement is not full-data execution evidence and
does not invalidate the earlier failed gate measurements.

Completion records now use a unique same-directory pending file, flush/fsync and
os.replace. Pending files are ignored. Malformed/incomplete completion records
are preserved under unique invalid-marker names and a fresh attempt may be built;
completed outputs with changed/unlisted Parquet are refused. No existing attempt
is deleted. The completion helper is included in the Silver code fingerprint,
so this change does not overwrite or silently reuse the previous code's output.

The tracked scripts/run_integration.py replaces reliance on the ignored prototype
for future runs. From the Windows host run:

```powershell
uv run --locked python -m scripts.run_integration check
docker compose up -d --wait postgres
uv run --locked python -m scripts.run_integration tests
# Optional full-data batch and rerun; NOT executed in this finalization:
uv run --locked python -m scripts.run_integration full
docker compose stop postgres
```

Full-data gates remain host >= 1,610,612,736 bytes and WSL >= 2,147,483,648
bytes, checked again before each full run. A separate fixture admission gate
requires 768 MiB host / 1 GiB WSL. During either run host free memory below
300 MiB, a failed host probe or unhealthy PostgreSQL aborts the owned batch
container. The default WSL distribution is used; host RAM is explicitly measured
on Windows. No credentials or machine-specific filesystem path is hardcoded.
Evidence goes to unique ignored runtime/integration-<id>/ directories.

New targeted checks: **17 passed** (11 completion-record/interruption cases, six
runner gate/monitor cases). Windows fast suite: **48 passed, 10 expected
integration skips**, 1.61 seconds. Fresh Linux Docker suite: **58 passed,
0 skipped, 0 failed**, 79.39 seconds. These targeted cases are included in the
58-test suite, not additional independent coverage counts.

Ruff, Linux Black (18 files unchanged), uv lock --check --offline, base/overlay
Compose config --quiet and Git whitespace checks passed after formatting. An
initial line-length finding was fixed. An initial runner invocation refused
PostgreSQL while its health check was still starting; after waiting for health,
the monitored suite passed. No required check remains failed.

Monitored suite evidence: runtime/integration-14501e1fc48a49cfbd177dcc80ce39f1/.
Sampled peak memory **565,287,321 bytes**, max PIDs
**276**, minimum sampled host availability
**833,757,184 bytes**. PostgreSQL was healthy throughout;
container exit 0, OOM=false, PID limit 512 and memory limit 1,610,612,736 bytes.
Samples are observations rather than absolute peaks.

Post-test database query: customers 200, daily_activity 201, represented events
272, live_events 0, predictions 0. Tests used rollback-only isolated schemas;
no fresh real-subset replay was needed for this finalization. The previous real
subset ingestion/replay evidence remains historical. PostgreSQL was stopped
cleanly after checks; all containers, images and persistent volumes were retained.

Rechecked original PDF/ZIP, all 19 restored starter members, all 13 source CSVs
and corresponding Bronze checksums: unchanged. Git ignore audit covered 120
local artifacts; all ignored, including secrets, source datasets, Parquet and
runtime evidence. No actual .env secret value or common credential pattern was
found in reviewed commit candidates. Evidence also includes runtime/finalize-
quality-20261123.log, finalize-quality-exits-20261123.json, finalize-hygiene-
20261123.json, finalize-db-state-20261123.log and finalize-integration-summary-
20261123.json. No GitHub CI, full-data run or later-phase implementation is claimed.

## Phase 3 dbt Gold verification - 2026-11-23

Decision: **PASS for the loaded-subset Phase 3 checkpoint; WARN for full-data
verification**. The implementation is ready for review and a later explicitly
approved commit. No files were staged or committed. Branch remains
feature/repository-foundation; HEAD remains 795087097071a34b61690bf95558591aade55ebd.

### Specification and actual inputs

Read all eight pages of the original PDF using pypdf text extraction (the first
console attempt stopped on a Windows encoding character; the UTF-8 retry read
all pages). No PDF rendering or alteration was performed. Reviewed Phase 1 DDL,
Phase 2 validation/Bronze/Spark/ingestion contracts, decisions and prior evidence.

Read-only SQL confirmed raw.daily_activity is 201 unique customer-day rows,
272 represented events, two observed dates (2026-11-09/10), 17,488.15 usage minutes,
482.336 data GB, 14 support calls and four late payments. The 200 profiles include
45 customers without historical activity. These are daily sums, not source
individual events; Gold sums them without event_count weighting.

### Models and semantics actually verified

- analytics_staging.stg_customers: view, nine profile columns unchanged.
- analytics_staging.stg_daily_activity: view, seven customer-day columns unchanged.
- analytics.customer_churn_features: contract-enforced table, **200 rows and
  200 distinct customer IDs**, exactly 15 columns, all physically NOT NULL.
  Exactly the shared 12 model feature names plus customer_id, snapshot_date and
  churned; the latter three are not model inputs. NUMERIC(12,2), SMALLINT/INTEGER,
  BIGINT support/late sums and DOUBLE PRECISION averages were inspected in SQL.
- Stable snapshot: **2026-11-10**, based on loaded history, not the full supplied
  CSV snapshot or today's date. Window is inclusive 2026-10-12 through 2026-11-10;
  denominator is the two observed source dates in that window, not 12 or 30.
- Gold SUM(avg_daily_minutes) = 8744.074999999999 and SUM(avg_daily_data_gb) =
  241.1680000000001. Multiplying by observed coverage reconciles to raw totals
  within the documented floating tolerance. Support sum 14; late-payment sum 4.
- All 45 no-history customers remain, with zero activity-derived aggregates and
  explicit days_since_last_activity=30. Known older activity uses actual recency
  across all history, even when it exceeds 30. The sentinel is an assumption,
  not an inferred source date. Empty historical coverage fails instead of
  substituting the wall clock. Profiles are static supplied attributes; no
  temporal profile-version history exists. Labels are copied only as targets.
- No live source is declared/read. A label-invariance unit case flips churned
  without changing the expected features. No ML, live-event or API code added.

### Executed checks and exact counts

Pinned dbt Core **1.9.10**, dbt-postgres **1.9.1**, Python **3.11.18**.
The optional gold group is locked separately; no dbt-utils package is used.
Resolving its compatible dependencies selected Black 25.12.0 / Pathspec 0.12.1;
the default environment was synchronized with uv sync --locked.

Successful monitored invocation:
`uv run --locked python -m scripts.verify_gold`.

- dbt debug: all checks including PostgreSQL connection passed.
- dbt parse and compile: passed (compile produced 41 successful compiled nodes;
  compilation is not counted as test execution).
- dbt build: **3 models succeeded, 38 data tests and 2 unit tests passed**,
  WARN=0, ERROR=0, SKIP=0 (43 total nodes).
- dbt test: **38 data tests + 2 unit tests passed**, WARN=0, ERROR=0, SKIP=0.
- Repeated dbt build: same **3 model successes + 40 test passes**, no warnings,
  errors or skips. These are repeated executions of the same tests, not 120
  distinct test cases. Both builds have exact sorted-row fingerprint
  b666f017d69c1a0c19390855ba65e62c and equal snapshot/count/aggregate summaries.
- Unit fixtures cover inclusive first day, excluded older days, date gaps,
  multi-event daily totals, support/late sums, different last-activity dates,
  old-only/no-history customers and label invariance. Five singular SQL tests plus
  generic column/key/category/relationship tests cover actual subset data,
  independent per-customer and aggregate raw reconciliation, exact schema and
  required historical coverage.
- Windows pytest: **51 passed, 10 expected integration skips**, 1.38 seconds.
- Fresh Docker regression pytest: **61 passed, 0 skipped, 0 failed**,
  77.69 seconds. Includes all existing Phase 1/2 tests, real Spark/PostgreSQL
  fixtures and three new Phase 3 contract/gate checks. The regression image is
  the preserved Phase 2 image; it mounts current code read-only and exercises the
  pre-existing Spark/psycopg runtime, not the new dbt Python environment.
- Ruff, locked Black --check --workers 1 (21 files unchanged), uv lock --check
  --offline and base/batch/dbt Compose config --quiet: passed. Git diff --check
  passed. The default Black process pool stalled on Windows; only the formatter
  processes launched for this task were stopped, and the single-worker check
  passed. No application or unrelated process was stopped.

Initial dbt debug connected successfully but failed its Git prerequisite;
Dockerfile.dbt now installs Git and the complete debug passed. A following
attempt was NOT RUN at 625,090,560 available host bytes (below the unchanged
768 MiB fixture admission threshold); it was retried only after memory recovered.
Both failed-attempt logs and gate evidence remain intact; no failed check is
presented as passed.

### Resource bounds and preservation

Dbt: 512 MiB RAM, equal memory/swap limit (no additional swap), 0.5 CPU,
128 PIDs, one dbt thread. Session work_mem=4MB, statement_timeout=60s,
lock_timeout=5s, parallel query and JIT disabled. Maximum sampled dbt usage across
successful commands: **141,243,187 bytes**, **8 PIDs**; all six command containers
exited 0 with OOM=false. Minimum sampled host availability during successful dbt
commands was 784,130,048 bytes, above the unchanged 300 MiB abort floor.
PostgreSQL remains capped at 384 MiB; final observed usage **44.03 MiB**.

Spark regression sampled peak: **558,366,720 bytes**, max **275 PIDs**; minimum
sampled host availability **465,940,480 bytes**, above abort floor. Exit 0,
OOM=false, original 512-PID/1536-MiB limits unchanged. Samples are observations,
not guarantees of absolute peaks. No Spark and dbt workloads ran concurrently.

Before/after raw profile/daily/live/prediction fingerprints match exactly.
They also match after the Spark/PostgreSQL regression. Gold remains identical
after regression. Original PDF/ZIP, all 19 restored starter members and all 13
source/Bronze checksum pairs were rechecked unchanged. All 30 previously
inventoried Phase 2 evidence files match their stored SHA-256 hashes.
Git hygiene checked 495 local artifacts, all ignored; no credential values or
common secret patterns were found among the reviewed Phase 3 candidates.
Generated dbt targets, logs and telemetry stay under ignored runtime/.

PostgreSQL was stopped cleanly (exit 0) after verification. The Gold table and
staging views persist in the existing volume. All containers, images and volumes
were retained. No unnecessary services, full-data ingestion or later-phase work
was started. **Full-data Spark/PostgreSQL integration and full-data Gold remain
NOT TESTED.** The latest recorded full-data eligibility check in this phase was
890,740,736 host bytes available versus 1,610,612,736 required; WSL met its gate.

### Evidence and reproduction

README and docs/decisions.md document invocation, environment-only credentials,
materializations, coverage and the inactive-customer policy. No real secret is
stored in profiles.yml; DBT_ENV_SECRET_POSTGRES_PASSWORD is supplied by Compose.
The supported route builds Dockerfile.dbt via docker-compose.dbt.yml, starts only
PostgreSQL, and invokes scripts.verify_gold from the Windows host. Each dbt
command gets a unique container and separate target/log directories; telemetry
records memory/PIDs and PostgreSQL health while preserving old evidence.

- runtime/gold-54f986c119b947158d1cce5550e0a534/: successful debug/parse/compile/
  build/test/build-repeat logs, run_results.json artifacts, gates and telemetry,
  raw before/after and Gold first/repeat summaries.
- runtime/gold-952d75f6ed4847cd8faf093a777ff27a/: initial missing-Git attempt.
- runtime/gold-da9811aa76d443559a53fababf981d4e/: refused memory-gate attempt.
- runtime/integration-58a6f5bd50334cc8bd89ff482d96249a/: 61-test regression logs,
  gate and resource samples.
- runtime/phase3-dbt-summary-20261123.json, phase3-regression-summary-20261123.json,
  phase3-source-integrity-20261123.json, phase3-hygiene-20261123.json,
  phase3-quality-final-20261123.log, phase3-quality-exits-20261123.json,
  phase3-gold-schema-20261123.log and phase3-final-resource-state-20261123.log.

Commit-readiness: ready for a scoped Phase 3 commit after user approval, with
subset-only verification disclosed. No commit, staging, push, merge or remote
creation was performed; main and existing Git history are unchanged.

# Phase 4 validation - 2026-11-23

## Verified subset execution

Gold subset: 200 customers at snapshot 2026-11-10, with 167 non-churn and 33 churn labels. Seed 42 generated 160 training and 40 held-out rows, using a stratified customer split. Three training-only CV folds compared Filter, Wrapper and Embedded feature selection. Mean CV average precision was 0.2820813241, 0.2855867424 and 0.2855867424 respectively. Wrapper won the documented deterministic tie order.

Selected numeric features: tenure_months, monthly_fee, avg_daily_minutes, late_payments_30d and days_since_last_activity. The three categorical features were retained. Preprocessing and feature selection were fitted on training data only.

Holdout: accuracy=0.625, precision=0.2142857143, recall=0.4285714286, F1=0.2857142857, ROC-AUC=0.5194805195, trapezoidal PR-AUC=0.1703866646, average precision=0.1958528351. Confusion matrix [[22,11],[4,3]]. Model threshold=0.50; risk boundaries are 0.30 and 0.70.

## Execution and quality evidence

Previous recorded focused ML tests: 43 passed. Previous ML-image regression: 98 passed, 6 Spark skips. Previous Spark regression: 61 passed with the ML module skipped. Previous dbt regression: 40 passed. Gold check, training, reload and monitored ML regression completed with exit code 0 and no OOM.

After correcting candidate-publication ordering, targeted tests/test_ml.py was executed in Docker with a read-only workspace mount: 48 passed in 9.73 seconds, 0 failed. This was a targeted regression, not a full retraining.

Model run: run-54b135dbf5c84012be772dd6e85d4d60.
Model version: churn-7dec7912d70b418289a1e2f47db2493c.

Artifact SHA-256 checks against current.json:
- churn_model.joblib: 71dce7729c9ef7e745dce35f8a52eeb3f520b79ec7c32ab1dedb6b398d525ac8
- metrics.json: 73a315f65ad9b5b9b50ee298df354e0672f402731335ababb1ea0c1032f9da6e
- feature_selection.json: 2a47e483821fb5603a4c46f0c1e4b8c7e2e6897ba9a3e8608e63

Saved database and source integrity evidence reported no unintended changes. The prior ML regression sampled peak memory was 129708851 bytes. Original runtime evidence remains ignored under runtime/.

## Limits

Only the 200-customer synthetic Gold subset was tested. Full-data ingestion, full-data Gold and full-data ML remain NOT TESTED. Predictive quality is weak on the small holdout and is not production or temporal-generalization evidence.

The recency sentinel 30 conflates missing history with possible actual 30-day recency. The loader enforces selected compatibility checks including scikit-learn but does not enforce every recorded dependency version. Joblib must be loaded only from trusted local artifacts: hashes detect corruption, not malicious pickle content.

## Phase 5 validation

2026-11-24

Baseline was a clean `phase5-airflow` worktree at
`25d7ae846ffa9d17b976831cabbc701555dce6ad`. Validation ran on Linux
with Python 3.12.14, Airflow 3.2.2, and Docker Compose 2.40.3.

| Check | Observed result |
| --- | --- |
| Focused Airflow tests | 14 passed, 0 failed, 0 skipped |
| Repository regression suite, including Airflow tests | 64 passed, 0 failed, 12 skipped |
| Compose configuration | Base, Spark, dbt, ML, and metadata configurations all passed |
| Shell syntax, Phase 5 Python lint and formatting, Git diff whitespace | Passed |
| Repository-wide lint and formatting | Ruff reported three existing line-length violations. Black reported two existing files to reformat. Both results are confined to `ml/train.py` and `tests/test_ml.py`. |

The regression skips cover six Spark tests, four PostgreSQL integration tests,
the ML module because the isolated Airflow environment omits the ML stack, and
the separately distributed instructor inputs. The original assignment PDF was
also unavailable in the worktree. The implementation used the Phase 5 task
requirements and the repository's existing assignment decision records.
The test runner reported one AnyIO pytest deprecation warning.

### LocalExecutor and Docker boundary

An isolated smoke used the real DAGs, Airflow API server, DAG processor,
scheduler and LocalExecutor, and the host Docker Compose CLI. Two temporary
PostgreSQL containers used RAM-backed data directories in separate fixture
projects. Airflow migrated the metadata database, discovered both DAGs in the
paused state, and launched the workflows through Compose after unpausing.
The data preflight checked PostgreSQL container health and ran the authenticated
connection headroom query against the fixture data database.

The scheduled and manually triggered batch runs both succeeded. Each launched
four stub containers in order for the Spark, dbt build, dbt test and Gold
readiness commands. The manually triggered ML DAG launched its two stub
commands in order. The training stub deliberately returned exit status 17,
and Airflow recorded a failed run with one attempt. The fixture projects were
removed after the checks. This validates the host execution boundary and
failure propagation with real processes and stub workloads.

The cloud smoke did not execute the real Phase 1–4 workloads, measure typical
workload connection peaks, validate the 8 GB Windows/WSL host, or exercise the
Windows PowerShell memory probe. Live Spark, dbt, Gold readiness, and ML
publication under Airflow remain untested. Cancellation cleanup was covered
by a mocked timeout test. No project data, existing PostgreSQL volume, model
artifacts, or runtime evidence were used during validation.

### High-severity remediation

The remediation started from clean WIP commit
`df7b97b17234246febde5a29821c291bce300e9d`. Validation used Airflow 3.2.2
on Linux with Docker Compose 2.40.3.

| Check | Pass | Fail | Skip |
| --- | ---: | ---: | ---: |
| Focused Airflow orchestration tests | 21 | 0 | 0 |
| ML regression with synthetic fixtures | 48 | 0 | 0 |
| Combined regression suite | 119 | 0 | 11 |
| Locked Python 3.11.18 foundation CI test commands, run locally | 70 | 0 | 13 |
| Docker Compose configuration | 5 | 0 | 0 |

The combined run skipped six Spark tests, four PostgreSQL integration tests
and the instructor inputs. The locked foundation environment additionally
skipped the Airflow import test and ML test module because those dependencies
are isolated from the foundation environment. Repository-wide Ruff and Black,
Bash syntax and Git whitespace checks passed. The ASTs of `ml/train.py` and
`tests/test_ml.py` matched the WIP baseline. GitHub-hosted CI was not run.

The remediation smoke used the real Airflow API, DAG processor, scheduler,
LocalExecutor, and Docker daemon. Separate RAM-backed fixture PostgreSQL
instances served metadata and the connection preflight. Stub Spark, dbt
and ML commands ran in disposable BusyBox containers. The live pipeline
images, database volumes, source data, model artifacts and prior runtime
evidence were not used. The cleanup-failure scenario injected a targeted
Docker CLI failure while the actual stub container was still running.

All six smoke scenarios passed, with zero failed or skipped scenarios.

1. The batch workflow completed normally and the owner record was cleared.
2. The training stub returned 17. Airflow failed the run and removed the
   owned container before releasing ownership.
3. SIGTERM delivered to the running Airflow task stopped the long-running
   training stub and cleared the record after verified removal.
4. An eight-second Airflow execution timeout stopped the long-running stub,
   failed the task, and cleared the record after verified removal.
5. Injected Docker kill failure left the container and ownership record
   intact. The next run was denied. Verified recovery removed both.
6. SIGKILL of the Airflow task left a running orphan and the ownership
   record. Admission was denied until the recovery command stopped and
   removed the matching container. The next stub run succeeded.

The fixture used a three-second Airflow supervisor socket cleanup timeout
to observe abrupt task death promptly. Production retains the Airflow default.
Fixture services and networks were removed. The 8 GB Windows/WSL host and
real workload resource peaks remain unverified. The memory gates apply at
admission, and manual ML readiness does not establish Gold freshness or the
latest batch's reconciliation status.

## Phase 6 Kafka foundation

Validated in Linux with Python 3.11.18, PySpark 3.5.3, Java 21,
Kafka 3.9.1 KRaft, and PostgreSQL 16.6. The consumer used the locked
`streaming` dependency group. The validation stack used its own Compose project,
volumes, and host ports. The PostgreSQL image could not read the sandbox-created
bind mount of `infra/init.sql` (mode 0600). The same bootstrap SQL was applied via
psql stdin to the isolated test databases before testing.

- **Pytest with Spark, PostgreSQL, ML, and streaming enabled:** 152 passed,
  2 skipped. Spark used the project Python 3.11 for its worker. The skips were
  the Airflow-native test (covered separately below) and the instructor-input
  check (the assignment data was unavailable and was not used).
- **Airflow 3.2.2 in its isolated Python 3.12 environment:** 21 passed,
  with one AnyIO pytest deprecation warning.
- **Repository checks:** Ruff, Black, `git diff --check`, and Compose config
  for the base and the streaming profile passed.
- **Kafka and PostgreSQL smoke:** The broker became healthy, topic creation
  succeeded, and repeating initialization preserved the topic. Five synthetic
  records included a duplicate ID, a malformed record, and a valid record after
  the malformed one. The primary group acknowledged the duplicate without
  creating another row. A refused database connection at offset 2 left the group
  at offset 2. Restarting with the correct port advanced it to offset 3. A fresh
  replay group independently reached offset 3. Two distinct live rows remained.
  The malformed record stopped two successive consumer runs at offset 3 and
  blocked the following record. An idle consumer exited cleanly on SIGTERM.
- **dbt isolation:** `dbt build` passed all 43 nodes both before and after the
  final smoke run. Gold rows matched exactly. Historical and serving counts were
  unchanged.
- **Resource verification:** The broker's configured 768 MiB memory and swap
  limits, one CPU, and 256 PID limit were confirmed via Docker inspection. The
  producer read cap and the native consumer fetch configuration were exercised.
  Sustained throughput and memory use on Windows/WSL were outside this run.

The smoke used synthetic data only. It exercised consumer process restart and
replay, while a unit test covers an ambiguous offset commit after a durable SQL
write. Single-broker failure tolerance, production transport security, and
long-running retention behavior remain unverified. The test services were stopped
with their named volumes retained.

### Phase 6 correctness remediation

- **Focused timestamp and numeric regressions:** 15 passed, 0 failed, 0 skipped
  (24 deselected). Both New York DST folds, an ordinary offset, a naive timestamp,
  and a conflicting instant in the repeated local hour were exercised. Numeric
  cases include negative underflow, zero, positive rounding, range, NaN, and infinity.
- **Streaming suite:** 39 passed, 0 failed, 0 skipped.
- **Repository-wide with Spark, PostgreSQL, ML dependencies, and streaming:**
  155 passed, 0 failed, 2 skipped, 12 deselected. The skips were the native Airflow
  import and unavailable instructor inputs. The deselected cases fit models.
  The ML-only subset had 36 passes, 0 failures, 0 skips, and the same 12
  deselections. No model fitting or historical ingestion was run.
- **Isolated Airflow 3.2.2 with Python 3.12:** 21 passed, 0 failed, 0 skipped,
  with one AnyIO pytest deprecation warning.
- **Local equivalent of the GitHub foundation Python environment:**
  `uv run --isolated --locked --group streaming python -m pytest -q` yielded 109
  passes, 0 failures, and 13 skips. The skips were optional ML, Airflow, instructor
  data, Spark, and PostgreSQL. All streaming tests ran. GitHub Actions now
  installs the streaming group and validates the streaming overlay. GitHub-hosted
  execution remains unverified. Windows development dependencies include
  IANA timezone data for the DST tests.
- **Manual Kafka/PostgreSQL smoke:** An isolated Compose project used Kafka
  3.9.1 and PostgreSQL 16.6 with `America/New_York` session time. The producer
  rejected `-1e-400`. Four valid broker records included a UTC event, its equivalent
  offset replay, a conflicting instant in the other DST fold, and a following
  event. The first two advanced the committed offset to 2 and stored one row.
  Two consumer attempts stopped at offset 2 with a conflict. The offset and row
  remained unchanged and the following event stayed unprocessed. The test used
  the repository bootstrap SQL via psql stdin and separate volumes.
- **Static checks:** Repository-wide Ruff and Black, Git whitespace checks, and
  Compose config validation for base, batch, dbt, ML, streaming, and Airflow passed.

Live Kafka/PostgreSQL and dbt smoke tests remain manual. The remediation smoke
did not rebuild Gold. Broker restart with a retained volume, retention expiry,
production TLS/authentication, and sustained Windows/WSL performance remain
unverified.

## Phase 6.5 Spark Structured Streaming

The integration test requires a fresh Compose project, unused host ports,
a fresh one-partition `telco.activity.raw` topic and an empty PostgreSQL
database initialized with `infra/init.sql`. The test publishes synthetic events
and seeds customer, historical daily activity and Gold sentinel rows. Use the
same dedicated project for each command below.

```bash
compose_test() {
  docker compose -p telco-phase65-test -f docker-compose.yml \
    -f docker-compose.streaming.yml --profile streaming "$@"
}
compose_test up -d --wait postgres kafka
KAFKA_TOPIC=telco.activity.raw compose_test run --rm kafka-topics
compose_test run --rm --build -e TELCO_TEST_SPARK_STREAMING=1 spark-streaming \
  python -m pytest -p no:cacheprovider -q tests/test_spark_streaming.py
compose_test stop kafka postgres
```

The smoke intentionally leaves a poison record and uses a temporary Spark
checkpoint to test multiple query restarts. Use fresh isolated services for
another run and preserve the existing volumes.

### Observed results

The Phase 6.5 suite passed **15 tests with zero failures or skips**, including
the real Kafka 3.9.1 → Spark 3.5.3/OpenJDK 17 → PostgreSQL 16.6 smoke. The
local Docker environment required its trusted CA and proxy during the image
build. Its rootless PostgreSQL process could not read the private bind mount,
so the same `infra/init.sql` was applied via `psql` standard input.

| Stored event | Customer | Type | `support_call` | `late_payment` |
| --- | ---: | --- | ---: | ---: |
| `missing` | 999 | support | 1 | 0 |
| `payment-1` | 1 | late_payment | 0 | 1 |
| `support-1` | 1 | support | 1 | 0 |
| `usage-1` | 1 | usage | 0 | 0 |
| `verify-rollback` | 1 | support | 1 | 0 |

Every row had 2.5 usage minutes, 0.5 GB and a UTC timestamp of
`2026-11-09T01:00:00+00:00`. Restarts used the retained Spark checkpoint.
The duplicate advanced the recorded next offset to 3 without adding a row.
An injected failure after the PostgreSQL commit left planned offsets with no
Spark completion marker. Replay completed that batch with the same rows.
A missing customer at offset 5 rolled back the batch and withheld completion.
After adding the customer, the same checkpoint replayed the batch successfully.
The malformed value at offset 7 blocked both attempts and rolled back the
valid record that preceded it in the same micro-batch. The conflict check used
the real PostgreSQL sink and confirmed rollback without overwriting the
original row. The test preserved the historical daily activity row and Gold
sentinel and kept predictions empty.

The rebuilt image with the connector jars embedded also ran the CLI against
the retained topic. It exited with status 1 at offset 7, and a separate
PostgreSQL query returned the same five rows and flags.

The separate repository regression run enabled real local Spark and PostgreSQL
and excluded the ML test module. It reported **133 passed, zero failed,
three skipped**. The skips were the optional Airflow dependency, instructor
inputs and the live smoke already run separately. Ruff, Black, Git whitespace
checks and Compose configuration validation for base, batch, dbt, ML,
Airflow and streaming passed.

## Phase 7A hybrid scoring validation

Verified `refs/heads/feature/phase6b-spark-streaming` at
`09ace105059b46ea66825980152a0d8a9b8da081`. The clean target worktree was created
at `/workspace/telco-hybrid-scoring` on local
`feature/phase7a-hybrid-scoring`. The original `work` checkout stayed clean.

Run the isolated unit cases with:

```sh
uv run --locked --group ml pytest -q tests/test_scoring_worker.py
```

To also run the PostgreSQL scenario, export `POSTGRES_HOST`, `POSTGRES_PORT`,
`POSTGRES_DB`, `POSTGRES_USER` and `POSTGRES_PASSWORD` for a fresh disposable
database with no `raw`, `analytics` or `serving` schemas. The integration test
initializes those schemas and leaves its fixture data in that database.

```sh
TELCO_TEST_SCORING_POSTGRES=1 uv run --locked --group ml \
  pytest -q tests/test_scoring_worker.py
TELCO_TEST_POSTGRES=1 uv run --locked --group ml \
  pytest -q tests/test_raw_ingestion.py
```

- Worker tests on PostgreSQL 16.6 Bookworm returned 9 passed, including one
  integration scenario. It executed the repository Gold SQL on two synthetic
  customers with 12 observation dates, including a date that aged out, and
  eligible, overlapping, future and duplicate live events. It checked the
  resulting feature values and controlled probabilities at both risk
  boundaries, reload and incompatible artifact handling, missing and stale
  Gold, advisory lock contention, repeat row counts and timestamps. A database
  constraint failed the second upsert and both existing rows were preserved.
  Before/after comparisons matched every row in the synthetic raw and Gold tables.
- Raw ingestion regressions against the same disposable instance returned 4
  passed. The other non-ML regression run returned 123 passed and 13 skipped.
  Skips covered optional Airflow, instructor inputs, PostgreSQL opt-in, Spark and
  Kafka. The selected ML contract tests that require no fitting returned 36
  passed and 12 deselected.
- Ruff, Black, Compose configuration and Git whitespace checks passed. No
  historical ingestion or model training ran.

The assignment PDF, original data and existing verified active model bundle
were absent. A serialized inference fixture exercised the real manifest
publisher and inference loader. Production-bundle scoring and calibration on
hybrid inputs remain unverified. The worker may scan historical coverage and
recent live events across customers even for a small batch. Large tables or
concurrent schema changes can exceed timeouts. There is no automatic retry.
The stored prediction schema has a timestamp and model version but no input
snapshot or event watermark, so detailed replay requires separately preserved
source state. The worker refuses a Gold snapshot outside the current window
and detects content drift through the checked profile and aggregates.

## Phase 7B FastAPI serving — 2026-11-24

Baseline: `975ce06b9c64bb76e714771690d06d25a616f984`, fetched from
`fix/phase7a-foundation-ml-deps` and verified equal to the requested SHA.
Implementation worktree: `/workspace/phase7b-fastapi`, local branch
`feature/phase7b-fastapi`. Existing `/workspace/telco-hybrid-platform` on `work`
was preserved. No commits, staging, pushes or PRs were performed.

Environment: Linux, CPython 3.11.18, uv 0.13.9, locked FastAPI 0.165.0,
Pydantic 2.14.4, Uvicorn 0.54.0, scikit-learn 1.7.2. The workflow's uv 0.13.7
was not executed here; the existing lock format is preserved. The isolated
Airflow run used Python 3.12.14, Airflow 3.2.2 and its published 3.12 constraints.
Foundation and Airflow workflow files remain unchanged; hosted CI was not run.

Commands (this sandbox used writable uv locations via
`UV_CACHE_DIR=/tmp/phase7b-uv-cache` and
`UV_PYTHON_INSTALL_DIR=/tmp/phase7b-python`):

```bash
uv lock
uv sync --locked --python 3.11.18 --group streaming --group ml
uv run --locked --group streaming --group ml python -m pytest -q
uv run --locked --group streaming --group ml python -m pytest -q \
  tests/test_ml.py tests/test_streaming.py tests/test_spark_streaming.py tests/test_spark_batch.py
uv run --locked --group streaming --group ml python -m ruff check .
uv run --locked --group streaming --group ml python -m black --check .
git diff --check
```

Final test results below are overlapping runs, not additive totals:

| Check | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Full locked Foundation-equivalent suite | 243 | 0 | 15 |
| API suite, real disposable PostgreSQL enabled | 65 | 0 | 0 |
| ML + Kafka + Spark contract suites, without Spark services | 101 | 0 | 7 |
| Hybrid worker, real disposable PostgreSQL enabled | 9 | 0 | 0 |
| Raw ingestion, real disposable PostgreSQL enabled | 4 | 0 | 0 |
| Isolated constrained Airflow suite | 21 | 0 | 0 |
| Real loopback Uvicorn HTTP endpoint smoke assertions | 3 | 0 | 0 |
| Compose configurations | 6 | 0 | 0 |

The full run's 15 skips were one native Airflow import, one opt-in API database
scenario, four raw ingestion database scenarios, one hybrid-worker database
scenario, six real Spark tests, one Kafka→Spark→PostgreSQL integration scenario,
and the unavailable instructor inputs. The database and native Airflow cases
were then exercised in the separate runs above. Real Spark execution and the
full streaming service chain were not run: Java/PySpark and a disposable Kafka
stack were not installed/started for this serving phase. All service-free Kafka
and Spark contract cases ran. The existing ML suite fits small synthetic fixtures
in temporary directories; no supplied data, production training or active project
artifacts were used.

API coverage includes all twelve missing fields and forbidden metadata/extra
fields, strict numeric types, numeric overflow, non-finite/negative/fractional
values, categorical domains, integral float compatibility, feature order,
OpenAPI's exact 12-field contract, artifact prediction threshold at 0.6 and both
risk boundaries. Serialized inference fixtures fail if fitted. Cache reuse,
version reload, corrupt current artifacts after caching, missing/checksum-invalid
bundles, incompatible sklearn/features/threshold, model-independent stored reads,
independent health dependencies, bounded limits, empty reads, aware timestamps,
malformed JSON and safe database errors are covered. Prediction requests never
open a database connection in the boundary tests. Stored-read tests assert
parameter binding and read-only connection settings.

Real PostgreSQL used the repository's exact 16.6 Bookworm image digest
`sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36`.
A dedicated `phase7b-api-validation` container exposed only
`127.0.0.1:55437`, with a 384 MiB memory/swap cap, 0.5 CPU, 128 PID limit
and 128 MiB tmpfs storage. Its fresh databases were initialized with
`infra/init.sql`; the API scenario seeded three synthetic rows with tied timestamps.
The real SELECT returned customer IDs 1 then 2 under limit 2, serialized aware
UTC timestamps and returned an empty array before seeding. All prediction rows
matched before/after API health, stored reads and inference. Hybrid integration
used a separate fresh `scoring_validation` database. Existing user databases,
containers and volumes were not used. The fixture container was stopped and removed.

With explicit fixture database environment variables exported, the integration
commands were:

```bash
TELCO_TEST_API_POSTGRES=1 uv run --locked --group streaming --group ml \
  python -m pytest -q tests/test_api.py
# Switch POSTGRES_DB to a fresh empty disposable database for the worker test.
TELCO_TEST_SCORING_POSTGRES=1 uv run --locked --group streaming --group ml \
  python -m pytest -q tests/test_scoring_worker.py
# Switch back to the initialized fixture database for raw regression tests.
TELCO_TEST_POSTGRES=1 uv run --locked --group streaming --group ml \
  python -m pytest -q tests/test_raw_ingestion.py
uv venv --python 3.12 /tmp/phase7b-airflow
uv pip install --python /tmp/phase7b-airflow/bin/python \
  -r requirements-airflow.txt pytest \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt
AIRFLOW_HOME=/tmp/phase7b-airflow-home /tmp/phase7b-airflow/bin/python \
  -m pytest -q tests/test_airflow_orchestration.py
```

The HTTP smoke created a temporary serialized inference fixture, started
`python -m uvicorn app.main:app --host 127.0.0.1 --port 58007`, and made real
HTTP requests. Health returned 200/ready with both dependencies, prediction
returned `1 / 0.7 / High`, and recent returned the two deterministically ordered
stored rows. Uvicorn exited cleanly and the temporary artifact directory was
removed. An initial smoke harness attempt failed to import the project because
its script lived in `/tmp`; setting the project PYTHONPATH fixed the harness.
No application code change was needed for that failure.

Ruff, Black (47 Python files) and Git whitespace checks passed. Compose config
validation passed for base, batch, dbt, ML, streaming and Airflow with validation-only
password environment values and no service startup. One Starlette warning says
HTTPX TestClient support is deprecated in favor of HTTPX2; existing HTTPX tests
pass. Isolated Airflow emitted one AnyIO pytest deprecation warning. Neither
warning was suppressed. Initial uv setup needed writable cache paths because
this sandbox's default home cache is read only.

**Readiness: WARN for production evidence; local implementation checks PASS.**
The original verified fitted bundle, PDF/ZIP and supplied datasets are absent.
No claim is made about that bundle's real-model compatibility, calibration,
accuracy, peak memory, throughput or complete batch→stream→worker→API flow.
Only trusted locally published fixtures were deserialized. Readiness hashes all
three bundle files on every probe and loads changed bundles; local file I/O has
no hard deadline. Database operations have bounded waits. No authentication,
TLS or rate limits exist, so retain loopback binding and restrict local access.
Use environment secrets and a SELECT-only database role. Review these changes
before committing; production artifact and end-to-end checks remain required
before treating this as a verified deployment.

### Phase 7B concurrency correction — 2026-11-24

The read-only audit confirmed that overlapping `ModelService.predict` calls can
nest native `threadpool_limits` contexts across threads and restore shared BLAS
limits in the wrong order. A single Uvicorn worker still executes synchronous
endpoints concurrently. The audit's controlled reproduction returned correct
fixture predictions but changed BLAS settings from 2 to 1 after both requests,
and restored 2 while the second prediction was still active.

The correction adds a module-level `INFERENCE_LOCK` in `app/main.py`, shared by
all API app instances, caches and artifact generations in that process. Cache
resolution completes and releases its own lock first. The inference lock spans
the entire existing `ModelService.predict` operation, including native context
entry, exit and exception unwinding. The cache and inference locks never nest.
Health and database reads do not acquire the inference lock. ModelService,
artifact safeguards, validation, thresholds, output schemas and storage behavior
are unchanged. Existing eight-file Phase 7B worktree changes were preserved;
no replacement worktree, staging or commit was performed.

Six deterministic regression cases issue two concurrent TestClient requests
using serialized inference fixtures. They cover an unchanged cache, publication
of a new generation during old-model inference, and a separate app/cache using
the new generation; each runs with both a successful and failing first request.
Events establish that the first prediction is held while the second reaches lock
acquisition. All event waits, lock acquisitions and thread joins in the test have
ten-second bounds, with no sleeps. The test instruments a real threading.Lock
for acquisition/ownership observations; it does not simulate exclusion.

These are **actual native-threadpool tests**, not only simulated-lock assertions:
they retain the real `ModelService` and real `threadpool_limits` context, set real
BLAS limits to 2 in an outer context, observe 1 during inference, and verify 2
after both requests. Each prediction also verifies all discovered native pool
settings in its executing thread match their values before context entry after
context exit, including exception unwinding. Context events must occur in the
order enter/exit/enter/exit while the calling thread owns the inference lock.
The outer native context restores pre-test limits. Tests fail rather than skip
if the environment has no native BLAS pool available.

The tests verify both response values, safe 503 on the controlled exception,
subsequent request success (no leaked lock), old/new generation probabilities,
and unchanged artifact bytes/mtime after test-only publication. Training,
Pipeline fitting, artifact publication and storage access are forbidden during
inference. Explicit fixture publication is test setup, never an inference action.
The fixture remains synthetic; the original verified trained model is absent.

Executed using CPython 3.11.18 and the existing unchanged lockfile:

```bash
uv run --locked --group streaming --group ml python -m pytest -q \
  tests/test_api.py -k concurrent_native
uv run --locked --group streaming --group ml python -m pytest -q \
  tests/test_api.py tests/test_ml.py tests/test_scoring_worker.py
uv run --locked --group streaming --group ml python -m pytest -q
.venv/bin/python -m ruff check --no-cache .
.venv/bin/python -m black --check --no-cache .
git diff --check
```

Sandbox uv calls set `UV_CACHE_DIR=/tmp/phase7b-uv-cache` and
`UV_PYTHON_INSTALL_DIR=/tmp/phase7b-python`, as in the original implementation.

| Correction verification | Passed | Failed | Skipped | Deselected |
| --- | ---: | ---: | ---: | ---: |
| New concurrent native regressions | 6 | 0 | 0 | 65 |
| Focused API + ModelService/ML + hybrid worker | 126 | 0 | 2 | 0 |
| Full locked Foundation-equivalent suite | 249 | 0 | 15 | 0 |

Runs overlap; counts must not be added. Focused skips were the opt-in API and
hybrid PostgreSQL integration scenarios. The full suite skipped native Airflow
(1), instructor inputs (1), PostgreSQL opt-in scenarios (6), real Spark tests (6),
and the live Kafka/Spark/PostgreSQL scenario (1). No disposable PostgreSQL service
was running (`docker ps` was empty); no database infrastructure was started for
this correction. Existing small synthetic ML fitting tests ran in the requested
full suite; production training, original datasets and sustained workloads did
not run. One pre-existing Starlette HTTPX TestClient deprecation warning remains.
Ruff, Black (47 Python files) and Git whitespace checks passed.

**Concurrency correction: PASS; locally ready for review before commit.**
Prediction throughput is intentionally serialized per process. Waiting predictions
have no separate queue bound or lock-acquisition deadline. A hung native inference
can delay subsequent predictions; health and stored reads remain outside that
lock, though they still use the shared application worker pool. Additional
processes have separate model copies and locks. This API lock does not protect
unrelated direct ModelService callers or other native-limit changes in the same
process; keep the worker/CLI workloads in their existing separate processes.
Real-model compatibility and complete end-to-end evidence remain unverified.

## Phase 7C — Streamlit dashboard — 2026-11-24

Implementation baseline `fb7a80239abf6315182415bd25243929f77852a3` exactly
matched fetched `feature/phase7b-fastapi`. A separate clean worktree was created
at `/workspace/telco-phase7c` on local `feature/phase7c-streamlit`.
`/workspace/telco-hybrid-platform` remains on its original `work` branch.
All implementation changes are unstaged and uncommitted; no push, merge or PR.

Inspected API request/response schemas, API tests, configuration, shared feature
validator/categories, SQL storage contract, dependency manifest/lock, CI,
README, decisions, validation and assignment source-distribution documentation.
The original assignment PDF/ZIP, supplied data and fitted active model are absent;
the pasted Phase 7C requirements and repository documentation define this scope.

Environment: Linux, CPython 3.11.18, uv 0.13.9, locked Streamlit 1.67.0 and
HTTPX 0.28.1. Existing backend package pins remain unchanged. Commands used
writable `UV_CACHE_DIR=/tmp/phase7c-uv` and
`UV_PYTHON_INSTALL_DIR=/tmp/phase7c-python` for uv setup:

```bash
uv lock
uv sync --locked --group streaming --group ml
uv run --locked --group streaming --group ml python -m pytest -q tests/test_ui.py
uv run --locked --group streaming --group ml python -m pytest -q
uv run --locked python -m ruff check .
uv run --locked python -m black --check .
uv lock --check
uv pip check
git diff --check
```

After locked sync, the test/format commands were executed directly through
`.venv/bin/python`, `.venv/bin/ruff` and `.venv/bin/black` in that same environment.

| Final check | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| UI suite (included in full run) | 34 | 0 | 0 |
| Full locked Foundation-equivalent suite | 283 | 0 | 15 |
| Compose configurations | 6 | 0 | 0 |
| Streamlit loopback health + page HTTP assertions | 2 | 0 | 0 |

The full suite skips native Airflow (1), absent instructor inputs (1), opt-in
PostgreSQL scenarios (6), real Spark (6), and live Kafka/Spark/PostgreSQL (1).
Airflow's isolated environment was preserved but not installed or rerun here.
No real PostgreSQL or streaming infrastructure was started. The full regression
suite fits its existing tiny synthetic ML fixtures in temporary directories;
no full supplied dataset or production model training ran.

UI tests cover exact methods/endpoints and twelve-field payload, category/feature
contract equality, timeout configuration, valid/empty responses, risk aggregation,
invalid numbers/categories/counts, 422/503/other HTTP errors, timeout and connection
failure, malformed JSON/rows/predictions and inconsistent readiness status. Errors
are sanitized. AST checks reject backend/model/database imports in UI files.
Streamlit AppTest verifies all twelve widgets, form submission and risk output,
rendering of stored rows, and service-failure rendering without app exceptions.

One UI test starts a real bounded loopback Uvicorn server with the existing
serialized inference fixture (no fitting). The UI HTTP client exercises all
three routes; AppTest uses that same real HTTP backend for empty stored results
and form inference. It returns controlled `1 / 0.7 / High`, never a real-model
verification. `read_recent` is a test-only empty stub; PostgreSQL is not involved.
Artifact bytes and modification times match before/after; the server is stopped
in `finally` and its thread joined with a ten-second bound. The dashboard itself
never publishes fixtures. The existing API tests cover inference side effects.

A separate subprocess ran `python -m streamlit run ui/streamlit_app.py` on an
available loopback port using the tracked configuration. `/_stcore/health`
returned `200 ok`, and `/` returned 200. Startup had a 15-second deadline and
network calls were bounded; the process terminated cleanly with exit 0. These
HTTP checks verify startup, while AppTest verifies script rendering and backend
connectivity. A real browser/mobile visual review was not performed.

Ruff passed; Black checked 51 Python files. `uv lock --check` resolved 102
packages; `uv pip check` confirmed 71 installed packages compatible. Compose
`config --quiet` passed for base, batch, dbt, ML, streaming and isolated Airflow
with validation-only password values, without service startup. CI workflow and
Airflow requirements are unchanged; hosted CI has not run. Git whitespace checks
passed. One existing Starlette HTTPX TestClient deprecation warning remains.
Initial test harness runs failed on relative AppTest paths, mock JSON null and
button selection; the harness was corrected and final runs above passed.

**Implementation PASS; deployment evidence WARN.** Original-model compatibility,
calibration, real database UI results, full batch→stream→worker→API→UI operation,
peak resource consumption and browser responsiveness remain unverified. No public
deployment was attempted. Before commit, review the unstaged diff; no known code
correction remains from local checks. Missing real-model/end-to-end evidence must
be obtained before claiming a verified production or complete assignment demo.

### Phase 7C audit correction — 2026-11-24

Applied in the same `/workspace/telco-phase7c` worktree on
`feature/phase7c-streamlit`, HEAD `fb7a80239abf6315182415bd25243929f77852a3`.
The five modified tracked files and five untracked implementation files were
preserved. The staging index remains empty; the original checkout remains clean
on `work` at `eedebe4b685cb6a08e500c8e999827de61f61b7d`.

The read-only audit reproduced `TELCO_API_BASE_URL` containing a newline:
`urlsplit` stripped the control character during validation, but HTTPX rejected
the original string with an uncaught `InvalidURL`. Streamlit AppTest recorded
an app exception. The audit also demonstrated duplicate customer IDs inflating
row-based metrics, although the current database primary key prevents those
rows through the normal backend.

The correction validates both environment and explicitly supplied API origins
with HTTPX and the existing origin-only policy. It rejects whitespace, C0/C1
controls, unsupported schemes, credentials, paths other than an optional root
slash, query/fragment components and invalid ports. A fixed
`Invalid API URL configuration.` DashboardError replaces HTTPX InvalidURL errors
at validation and request boundaries. No URL or server exception text is echoed.
HTTP/HTTPS loopback configurations, IPv6, endpoint paths, twelve-feature payload,
bounded timeouts, model contract and Streamlit rendering remain unchanged.
`parse_recent` rejects duplicate customer IDs before returning any rows for
metrics, using the existing sanitized invalid-response error; it does not deduplicate.

New deterministic tests use mocked HTTP transports and AppTest, with no external
network calls. Coverage includes newline, carriage return, tab, NUL, other C0/C1
controls and DEL; malformed IPv6 rejected by HTTPX itself; HTTP/HTTPS and IPv6
success; unsupported schemes, credentials, paths, query/fragment and invalid
ports; safe InvalidURL conversion for health/recent/predict; and invalid-config
AppTests that forbid HTTP requests and assert no app exceptions. Duplicate-row
AppTest coverage forbids summary calculation and asserts no metrics; unique rows
remain unchanged. NUL is tested through the explicit client argument because OS
environment variables cannot contain it. An initial test attempted an OS NUL
value and failed in the harness; the final test uses that explicit argument.

Final verification used the existing locked CPython 3.11.18 environment:

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/phase7c-fix-ui-final tests/test_ui.py
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/phase7c-fix-full-final
.venv/bin/ruff check --no-cache .
.venv/bin/black --check --no-cache .
UV_CACHE_DIR=/tmp/phase7c-uv UV_PYTHON_INSTALL_DIR=/tmp/phase7c-python \
  uv lock --check --offline
UV_CACHE_DIR=/tmp/phase7c-uv uv pip check
git diff --check
```

| Correction check | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Focused UI suite | 67 | 0 | 0 |
| Full locked Foundation-equivalent suite | 316 | 0 | 15 |
| Compose configurations | 6 | 0 | 0 |

Runs overlap. Ruff and Black passed (51 Python files). Lock consistency resolved
102 packages; all 71 installed packages were compatible. Compose `config --quiet`
passed for base, batch, dbt, ML, streaming and Airflow with validation-only password
values, without starting services. Tracked and untracked whitespace checks passed.
Dependencies/lock, CI, API backend, database schema, Streamlit rendering file and
runtime configuration were not changed by this correction.

The full suite still skips native Airflow (1), instructor inputs (1), opt-in
PostgreSQL scenarios (6), real Spark (6), and the live streaming chain (1). Existing
small synthetic ML regression fixtures ran; no production model training, full
dataset processing or sustained Kafka/Spark workloads ran. The existing bounded
real loopback serialized-inference UI test passed in both runs. One pre-existing
Starlette HTTPX TestClient deprecation warning remains. Isolated Airflow and hosted
CI were not rerun. No additional browser smoke was needed for this error-boundary
change; AppTest repeated the malformed-configuration case successfully.

**Audit fixes PASS; code ready for review before commit.** Both reported findings
are resolved. Trained-model, real database-backed dashboard, mobile responsiveness
and complete pipeline evidence remain outside this correction and unverified.
The original instructor PDF remains absent. No commit, staging, push or PR occurred.
