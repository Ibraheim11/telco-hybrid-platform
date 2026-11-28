# Final Airflow delivery evidence — synthetic fixture

Status: PASS for the requested synthetic execution and automated checks.
Baseline HEAD: cb5e521742bbe70797de438bf322b713067308b4; branch: work.
This package supersedes the missing-runtime status of the earlier cleanup report;
all 27 earlier changed files and all committed integration evidence remain unchanged.

## Actual Airflow execution

Airflow 3.2.2 ran with Python 3.12.14, a real scheduler, LocalExecutor, DAG
processor, execution API and fresh PostgreSQL metadata. These were explicit manual
triggers, not dag.test, mocks, manually written success states or task clears.
Automatic cron scheduling was disabled. Global concurrency was one. ML was
triggered only after Batch SUCCESS and independent Batch assertions passed.

| DAG | Run ID | Task | State | Attempt |
| --- | --- | --- | --- | --- |
| telco_batch_pipeline | batch-delivery-290f9141 | load_and_validate_gold | SUCCESS | 1 |
| telco_ml_training_pipeline | ml-delivery-290f9141 | validate_gold_and_train | SUCCESS | 1 |

Batch ran 2026-11-28 18:47:17–18:49:14 UTC; ML ran 18:50:02–18:50:48 UTC.
Use final-airflow-state.txt for exact database timestamps and task states.
Both DAGs were paused afterward. No ownership lease or reserved workload container
remained. Both tasks completed cleanup successfully; no DAG retry was needed.

## Historical and model results

- 80 synthetic customers, 160 events/customer-day rows on two historical dates.
- Source CSV/Bronze SHA-256 equality and all completed Silver Parquet hashes pass.
- Parquet and PostgreSQL raw counts: customers 80, daily_activity 160.
- Gold analytics.customer_churn_features: 80 rows; duplicate daily grains: zero.
- dbt build: PASS=43; subsequent tests: PASS=40, WARN=0, ERROR=0, SKIP=0.
- Filter, Wrapper and Embedded selection evaluated; Filter selected on train CV.
- Published fixture model: churn-918ffc1ab6014583b6fa4ded67138f96.
- Model/metrics/selection hashes and immutable completion manifest verified.
- Saved model reloaded successfully; inference passed on all 80 Gold records.

Holdout accuracy/F1/ROC-AUC/average precision are 1.0 on this intentionally simple
synthetic fixture (64 training, 16 holdout rows). These numbers do not establish
original-data, production or temporal generalization performance.

The saved model binary is retained privately under the fixture checkout's
artifacts/runs/run-52c150e4d403491b8ece3fb700e86d80/ directory. Its SHA-256 is
54252acb4f5121e719dd90364edae314f87d471838e30651937fd4147a250024.
The evidence contains its genuine manifest, metrics, selection and reload output;
binaries are excluded from Git as required by the repository evidence policy.
The original trusted-model directory was not used or overwritten.

## Isolated runtime and trusted builds

Project: delivery-290f9141. Data port: 35433; metadata: 35434; local API: 38080.
Fresh volumes delivery-290f9141_postgres_data and
 delivery-290f9141_airflow_metadata are preserved. The runtime checkout is:
/workspace/telco-hybrid-platform/runtime/delivery-290f9141/checkout.
Its source DAGs and launcher match the local approved fix byte for byte.
Runtime-only Compose changes select the rebuilt images and omit the inaccessible
rootless init.sql bind; the unchanged SQL was applied through psql stdin.
Recorded runtime Compose files and fixture setup source describe those changes.

No workload images/build cache were available. Batch, dbt and ML were rebuilt
sequentially from temporary copies of the approved Dockerfiles, retaining the
original context, ignore rules, pinned dependencies and uv.lock. Environment
adjustments mounted the existing system CA bundle as an ephemeral BuildKit
secret, used verified HTTPS Debian/Python sources and resolved the configured
proxy hostname to the host-observed proxy address. The session CA was not baked
into layers; TLS verification was never disabled and no untrusted CA imported.
Image IDs and tags are in image-identities.txt. Approved source Dockerfiles
remain unchanged.

Build cache caused total cgroup usage to approach the 8 GiB limit. Reclaimable
file cache was accounted separately before workload admission; this was an
estimate, not a guarantee. Recorded memory.max pressure events increased, but
OOM and OOM-kill counters remained zero. Container memory/CPU caps stayed at
1536 MiB/1 CPU for Spark, 512 MiB/0.5 CPU for dbt and 768 MiB/1 CPU for ML.
No build overlapped a DAG workload. No generous-memory-headroom claim is made.

Both DAGs were paused, Airflow processes stopped, and fresh database containers
stopped with exit 0. All volumes, fixture outputs, checkpoints and images remain.
The unrelated original PostgreSQL container/volume was left untouched.
No global cleanup, prune, forced removal or volume deletion occurred.
Private credentials and generated local-login passwords remain outside evidence.

## Checks, attempts and limitations

Final clean-environment locked suite: 396 passed, 15 skipped. Isolated Airflow
suite: 77 passed. Ruff, Black, lock consistency, all six source Compose configs
and Git whitespace checks passed. Skipped integration/private-data admission
checks are explicitly recorded; these counts are not additive across suites.

Genuine failed setup/verification attempts are retained:
1. Initial build could not resolve the configured proxy; corrected with the
   host-observed proxy mapping. apt then needed read access to the temporary
   public CA mount; mode 0444 corrected that without changing trust.
2. A conservative resource gate counted only inactive cache and refused admission.
   A read-only calculation then included clean, unmapped reclaimable file cache.
   The already queued run remained paused, with no scheduler, until this passed.
3. Test invocations inherited runtime timeout overrides (180/240 seconds), so
   five default-budget assertions failed. Removing runtime environment settings
   restored the unchanged suites to 396/77 passes; no source fix was needed.
4. Headless UI capture attempts failed due missing bundled Chromium and later
   rendering/timeouts with system Chromium. No screenshot was invented.
   Existing genuine Streamlit screenshots remain in the prior integration package.
5. Process-environment inspection was denied during shutdown; recorded PIDs,
   exact command lines and process groups were verified instead. API shutdown
   exceeded the helper's 20-second observation limit; later read-only observation
   confirmed all three groups inactive without a second signal or force.

No DAG execution failed. The original Assignment 05 V2 PDF is unavailable, so
this report checks the supplied requirements and repository docs rather than
claiming direct PDF verification. No original instructor data/model was validated.
There are no known remaining execution blockers in the requested synthetic scope;
new Airflow UI screenshots remain unavailable. Final Git publication still needs
explicit approval for the exact file set.

## Reused assignment proof and submission

The unchanged ../p9b2-a262e179/ package supplies genuine Kafka telco.activity.raw
→ real Spark Structured Streaming → raw.live_events, hybrid worker →
serving.predictions, FastAPI, Streamlit and duplicate/checkpoint replay proof.
Its PROVENANCE.md limitations apply. All 29 original inventory entries were
verified; no completed Kafka/API/UI workflow was rerun for this task.

The historical chain now has genuine real-Airflow proof for CSV → Bronze →
PySpark Silver → PostgreSQL raw → dbt Gold → Filter/Wrapper/Embedded → saved model.
Two DAGs, producer/topic setup, Dockerfiles/Compose, uv.lock, tests, CI and README
are present. Original-data performance and direct PDF compliance remain unclaimed.

Delivery URL:
https://github.com/Ibraheim11/telco-hybrid-platform/tree/feature/phase7c-streamlit
GitHub still reports this as the default branch. The new local changes are not
published yet. PRESERVATION.md gives one exact combined staging allowlist and the
minimum proposed commit. Nothing is staged, committed, pushed or merged.

## Evidence provenance and integrity

Command JSON files record actual arguments, working directory, UTC start/end,
exit status, duration, output filename and sampled total cgroup memory. Companion
text files contain actual merged output. Sources with -source.txt preserve capture
procedures; draft and corrected procedures are distinguished by their filenames
and retained failures. Runtime settings and synthetic fixture CSVs are included.
Password values, JWT material and local login secrets are redacted from logs.

inventory.json covers every other file in this directory and excludes only itself
for a non-recursive digest. The final preservation check verifies directory
coverage, all hashes, old manifests, the original 27 changed-file hashes, empty
Git index and exact allowlist coverage. No generated success state or timestamp
was substituted for observed evidence.
