# Architecture decisions and open contracts

Authoritative source: Assignment 05 V2, eight pages, and the original starter ZIP.
Pages 3-4 define directories; pages 5-6 define contracts; page 7 defines phase gates.
The ZIP has no separate architecture image; page 2 provides the architecture flow.

## Foundation decisions

- Python is restricted to 3.11, with 3.11.18 selected in .python-version.
  Phase 1 used development dependencies only. Phase 2 adds psycopg and optional
  PySpark; Phase 3 adds isolated dbt dependencies. Kafka, Airflow, FastAPI and
  ML packages remain deferred.
- PostgreSQL 16.6 Bookworm is pinned to the digest actually validated locally,
  recorded in Compose and validation.md. This makes the selected image repeatable.
  This is a local assignment baseline, not an assertion of current security status.
- PostgreSQL alone is configured: 384 MiB memory/no extra swap, 0.5 CPU, 30
  connections, local-loopback port 5433. No automatic restart. Named Docker
  storage survives container restarts. Never remove the volume without approval.
- DDL creates raw.customers, raw.daily_activity, raw.live_events and
  serving.predictions. analytics is reserved for dbt; do not pre-create its Gold
  relation and conflict with dbt materialization.
- Following page 3's customer-day grouping, daily_activity has customer/date PK,
  daily measure sums and event_count. It is not the source event table. Alternative:
  retain individual events in an additional relation later if needed for auditing.
- Live event_id is the deduplication key. Customer/date is the batch upsert key;
  customer_id is the latest-score upsert key. Future loaders must use ON CONFLICT
  with replacement values for daily totals, not additive retries. No loaders exist yet.
- Live timestamps are TIMESTAMPTZ. Derived flags must agree with event_type.
  Predictions enforce the PDF's exact 0.30/0.70 risk boundaries and valid probability.
- init.sql is transactional and safe to reapply to the same schema. IF NOT EXISTS
  does not migrate changed table definitions. Future schema evolution needs explicit
  migrations. Docker entrypoint initialization runs only on an empty data volume.
- The source dataset is distributed separately, never via Git; see source-data.md.
- An empty local baseline commit anchors clean main; implementation stays on
  feature/repository-foundation. No GitHub remote, push, merge or publication.

## Phase 2 resolved contracts

- Snapshot date is the maximum historical activity_date, never the wall clock.
  The supplied snapshot is 2026-11-20; its inclusive lookback is
  [2026-10-22, 2026-11-20]. Data observed: 2026-11-09 through 2026-11-20.
- `_30d` retains its mandatory name. Only supplied observed records inside the
  30-calendar-day window count. No missing days/events or values are fabricated.
- The future historical daily-average denominator is the number of distinct
  observed source activity dates in that window, shared across customers: 12 for
  the supplied data. It is neither per-customer active days nor an assumed 30.
  A gapped two-date fixture tests this distinction, including a customer with only
  one active date. Gold formulas are documented/tested as contracts, not implemented.
- All CSVs are validated before Spark/warehouse writes: exact ordered headers,
  nonempty fields, schema-compatible ranges, finite nonnegative numeric values,
  binary labels/flags, allowed categories, unique profile keys, event IDs, customer
  associations and ISO dates agreeing with filenames. No silent casts, imputation,
  trimming or quarantine/drop policy: invalid input fails with bounded error samples.
- Identical repeated event IDs with equal typed payloads collapse deterministically;
  differing payloads sharing an ID fail. Profiles with repeated IDs always fail.
  Numeric formatting differences such as 1.0 and 1.00 are semantically equal.
- Source/Bronze bytes are unchanged. Bronze is content-addressed and has a complete
  collision/checksum preflight. Spark reads Bronze, not mutable source files.
- Actual PySpark DataFrame operations validate typed records, deduplicate events,
  and group by customer_id/activity_date. Daily usage/data/flags are sums;
  event_count counts unique events. No daily rows are manufactured for inactive
  customers. All profiles, including inactive customers, are retained separately.
- Silver Parquet outputs are immutable attempts, addressed by source, code and uv.lock
  checksums. Completion records hold output checksums and source validation/window
  metadata. Count/event/measure totals reconcile before publication. Failed attempts
  remain for inspection and are not treated as completed output.
- PostgreSQL uses existing Phase 1 customer/customer-day schemas unchanged. COPY
  streams one Spark output partition at a time into temporary staging; constraints
  and transactions protect both tables. Equal existing rows are accepted, new keys
  inserted, conflicting existing values refused. This conservative policy replaces
  the earlier proposed replacement-upsert approach to preserve existing user data.
  An explicit correction/migration policy can be approved later. No loader deletes
  unrelated rows. An advisory lock plus table locks protect the conflict preflight.
- Double-precision daily measures compare with max(1e-9 absolute, 1e-12 relative)
  tolerance for harmless floating summation-order differences across input scopes.
  All keys, counts, flags and profile values compare exactly. Accepted roundoff
  differences are no-ops: stored values are preserved, never rounded/replaced.
- No live events are read and no Gold relation is built. The full historical Silver
  remains available even if future input spans more than 30 days; Gold applies its
  snapshot lookback rather than discarding older raw history here.
- PySpark is isolated in a batch-only Compose overlay: local[1], 512 MiB driver,
  four shuffle partitions, no broadcast joins/cache, 1536 MiB container hard limit.
  Database remains 384 MiB. Input/code mounts are read-only. No additional services
  such as Airflow/Kafka are introduced. Windows/WSL Java configuration is untouched.
- Fixture execution exposed Spark's native block-manager thread pools exceeding a
  256 PID cap. The batch overlay therefore caps PIDs at 512, JVM processor count
  at 1, thread stacks at 512 KiB, and RPC/shuffle thread settings at 2. Memory/CPU
  limits remain unchanged. This is isolated to batch containers, not host settings.
- The uv optional group's static base dependency metadata matches Apache Spark's
  [v3.5.3 setup.py](https://github.com/apache/spark/blob/v3.5.3/python/setup.py):
  Python >=3.8 and py4j==0.10.9.7. This avoids downloading the large sdist just to
  resolve a lockfile, using uv's documented dependency-metadata feature. No PySpark
  extras are used; revisit this metadata before enabling extras. Actual Spark
  installation still uses the source hash pinned by uv.lock.

## Deferred decisions before later phases

- Phase 7A resolves the [live window and feature merge](#phase-7a-hybrid-scoring).
- Choose evaluation metrics, split/selection strategy, binary prediction threshold
  and unspecified API response shapes in the ML/API phases.
- Use staged batch/training/live service groups on the 8 GB host. Real Kafka and
  Spark Structured Streaming remain required; no substitutes are planned.

## Phase 3 historical Gold contracts

- Read all eight original assignment PDF pages before implementation. Page 5
  supplies the exact 12 features; page 7 permits a key-consistent subset at the
  checkpoint. There is no formula or inactive-customer sentinel specified in the
  PDF; the choices below resolve those details consistently with Phase 2.
- raw.daily_activity is already one customer-day, with summed measures/flags and
  event_count. Staging is a pass-through view, not another event-level aggregation.
  Existing raw tables, keys and data are unchanged. Gold never reads live_events.
- dbt's target schema is analytics. Gold is the table
  analytics.customer_churn_features; staging views use the default dbt custom
  schema convention, analytics_staging. No global generate_schema_name override
  is needed. Gold rebuilds replace only dbt-owned relations; raw is read-only.
- Gold has exactly 15 columns: customer_id, snapshot_date, the 12 app.config
  features and churned. IDs, snapshot and label are metadata/target, never derived
  feature inputs. Contract-enforced PostgreSQL types and NOT NULL constraints
  complement uniqueness, accepted-value and relationship data tests.
- Snapshot is MAX(raw.daily_activity.activity_date). Include snapshot-29 through
  snapshot, both endpoints, and divide each customer's window usage/data sums by
  COUNT(DISTINCT activity_date) across the entire observed window. Never use
  customer-specific active days, event_count or a constant 12/30 as denominator.
- Left joins retain every customer. With no activity in the window, usage/data
  averages and support/late counts are zero. Recency uses the latest activity in
  all available history, even before the window, so known recency may exceed 30.
  Customers with no history receive the explicit deterministic sentinel 30;
  this sentinel denotes missing history, not an invented last-activity date.
- No historical dates means no defensible snapshot. Gold constraints and the
  historical_coverage_required test fail rather than substitute today's date.
  No null source field is silently imputed; raw constraints already reject it.
- Preserve profile SMALLINT/INTEGER/NUMERIC(12,2), float8 daily averages and BIGINT
  summed support/late flags. No rounding, stringification or event-count weights.
  Floating reconciliation uses tolerances, not exact floating sum equality.
- Native dbt unit tests use isolated inline fixtures, not inserts into raw. They
  cover inclusive boundaries, gaps, multiple-event day totals, old-only/no-history
  customers and invariance of features when labels change. Data tests reconcile
  actual customer values, totals, types, coverage and key/label integrity.
- dbt-postgres 1.9.1 and dbt-core 1.9.10 are pinned in the optional gold group and
  uv.lock. No dbt-utils package or new Python default dependency is needed.
  profiles.yml contains environment references only; the DBT_ENV_SECRET_ prefix
  keeps the password redacted in dbt logs. Git is installed in the dbt image for
  dbt debug's prerequisite check.
- Bounded dbt execution: one thread, 512 MiB RAM/no extra swap, 0.5 CPU, 128 PIDs;
  PostgreSQL retains its 384 MiB cap. Session options cap statements at 60 seconds,
  lock waits at five seconds, work_mem at 4 MiB, disable parallel query and JIT.
  scripts.verify_gold uses the existing fixture admission gate and 300 MiB abort
  floor, preserves raw fingerprints and compares repeated Gold builds. It does
  not run full-source Spark or change the established full-data gates.

Implementation references: [Postgres profiles](https://docs.getdbt.com/docs/local/connect-data-platform/postgres-setup),
[custom schemas](https://docs.getdbt.com/docs/build/custom-schemas),
[native unit tests](https://docs.getdbt.com/docs/build/unit-tests), and
[secret environment variables](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var).

## Phase 4 ML contracts and choices

- Re-read assignment feature/artifact/ML checkpoint contracts and Phase 3 SQL,
  schema and test evidence before implementation. Inspect actual Gold types and
  category/label distributions; do not change raw, staging or Gold SQL/data.
- Exactly 12 ordered input features come from app.config. The ID is used for
  deterministic ordering/split audit only; snapshot is provenance; churned is y.
  No one-hot encoding, scaling, selection or classifier sees these metadata
  columns. Gold reads are read-only repeatable-read, with schema/label/uniqueness,
  category, missingness and finite/nonnegative/integer numeric validation.
- Gold's observed-date denominator and no-history recency sentinel are inherited
  unchanged. Sentinel 30 conflates missing history and known 30-day inactivity;
  no artificial date or learned imputation is added. Profiles are static supplied
  attributes; a customer-random split is not evidence of temporal generalization.
- Sort by ID, split 80/20 stratified with seed 42 before any learned fit. Require
  >=4 per class overall and >=3 per class in training; otherwise fail rather than
  fabricate samples or silently use a dummy/single-class classifier. Train-CV has
  min(3, minority training count) shuffled stratified folds; every fit has at least
  two samples per class at the supported minimum.
- Compare five-of-nine numeric selection with fixed categorical handling:
  Filter=finite ANOVA F score, Wrapper=RFE with balanced logistic regression
  (step 2), Embedded=top five absolute L1 logistic coefficients, including stable
  zero-coefficient ties if the small sample has too little signal. StandardScaler
  and selectors live inside the training-fold pipeline. Constant-column filter
  scores become zero. All categorical features are retained, with domain-fixed
  allowed one-hot categories; this vocabulary is a schema, not a test-data fit.
- Use identical folds and a balanced L2 logistic classifier for fair comparison.
  Choose highest mean training-CV average precision; ties follow Filter, Wrapper,
  Embedded order. Record per-fold scores and encoded/original feature mappings.
  This method-selection CV score is not an unbiased generalization estimate.
- Refit the winning pipeline only on training rows, evaluate one predeclared
  holdout once and freeze threshold at 0.50. Do not tune methods or thresholds on
  the holdout. Record confusion matrix and accuracy/precision/recall/F1, ROC-AUC,
  trapezoidal PR-AUC and separate average precision. Report null areas without
  both labels; undefined precision/recall/F1 use zero by explicit policy.
- Risk category boundaries remain <0.30, [0.30,0.70), >=0.70. Return Low/Medium/High
  to match existing PostgreSQL constraints and PDF examples; these are distinct
  from the binary prediction threshold. No inference-time fit or DB write exists.
- Metadata records seed, exact feature order, selection/split/customer IDs, Gold
  snapshot/fingerprint, timestamp, unique model version and dependency versions.
  A repeated training run may have different IDs/timestamps but identical fitted
  predictions; binary artifact hashes are not claimed reproducible across runs.
- Atomic coherent bundles: write/fsync immutable run files and completion hashes,
  update convenience mirrors atomically, then replace current.json last. Inference
  resolves only the committed immutable run. Interrupted attempts remain for
  diagnosis; old committed runs are never deleted. Joblib inputs must be trusted
  local publisher outputs; checksums do not make arbitrary pickle data safe.
- ML dependencies are pinned in an optional ml group; the default environment
  stays small. Linux ML image caps RAM at 768 MiB with no extra swap, 1 CPU,
  128 PIDs; native thread pools are pinned to one and CV n_jobs=1. Existing host/
  WSL gates and the 300 MiB abort floor remain unchanged. No full-data or later
  phase service is invoked by this implementation.

Selection/pipeline references: [leakage prevention](https://scikit-learn.org/stable/common_pitfalls.html),
[feature selection](https://scikit-learn.org/stable/api/sklearn.feature_selection.html),
and [average precision](https://scikit-learn.org/stable/modules/generated/sklearn.metrics.average_precision_score.html).

## Phase 5 decisions

- Use Airflow 3.2.2 on Linux/WSL with LocalExecutor, one scheduler, one API
  worker and one DAG parser. Airflow's execution API is loopback-only.
  The scheduler's host process invokes Docker Compose with argument vectors.
  Workload images keep their existing limits. The host requires Docker client
  access, so this setup is for trusted local DAG code.
- Give Airflow its own PostgreSQL service and named volume in a separate Compose
  project. A PostgreSQL metadata backend supports LocalExecutor and keeps its
  connection traffic off the Telco instance. The metadata cap is 25 connections
  with pooling set to two per process plus one overflow. The Telco DB retains
  its 30-connection limit. Each workload checks the Telco container health,
  performs an authenticated read-only SQL check, and reserves operational
  headroom by requiring eight vacant non-reserved slots at admission.
- One task per DAG holds the interprocess lock across the complete sequence.
  This keeps ML's readiness check and training together and prevents Airflow
  training from running between raw load, Gold build and Gold validation. Stage
  logs identify individual commands. Retrying a run repeats its full sequence.
  The batch uses the existing Bronze, Silver and raw ingestion contracts and
  processes the supplied dataset as a whole.
- The launcher requires prebuilt local images and records the Docker engine
  and a unique ownership label before requesting creation. Compose starts an
  inert container with a bounded lifetime, and Docker exec starts the workload
  after the container ID and ownership label match. The Airflow operator's
  termination hook interrupts execution once. Cleanup verifies ownership,
  terminates the container without a publication grace period, verifies removal,
  and clears the durable record. Repeated cancellation during cleanup does not
  reenter it. An uncertain launch, failed cleanup, or abrupt process death
  leaves the record in place and blocks admission until verified recovery.
- DAGs start paused. The manual training DAG has zero automatic retries and
  delegates publication to the Phase 4 logic. Its readiness check validates
  the available Gold snapshot without requiring a successful latest batch
  or dbt reconciliation marker.
- Resource admission checks combine the available Linux/WSL memory, available
  physical Windows memory on WSL, and Docker engine capacity. Checks occur
  before each job and the existing container caps remain in force. There is no
  whole-stack memory guarantee or cross-workflow transaction across Spark, dbt
  and ML. Gold may have been built before a later validation failure.

## Phase 6 Kafka streaming foundation

- Reuse `raw.live_events`, its `event_id` primary key, and its customer foreign
  key. Streaming inserts into this relation and relies on the existing customer
  dimension for referential integrity. Batch retains its customer/day grain,
  transactional publication, and rejection of conflicting input. Gold's dbt
  sources continue to be the historical customer and customer-day relations.
- The live JSON contract follows the live table. The producer keys messages by
  stable event ID, normalizes explicit timestamps to UTC, and derives the two
  flags. Historical events carry a date and two independent flags. A conversion
  rule that assigns live timestamps/types to those rows remains unresolved.
- Consume serially in broker offset order. Accept older timestamps as supplied.
  Event-time ordering, watermarks, lateness thresholds, and any reconciliation
  of live data into Gold require a separate contract.
- PostgreSQL commits the record before the client synchronously commits the
  individual Kafka offset. The primary key arbitrates concurrent inserts.
  A separate READ COMMITTED query checks the stored values if the insert lost the
  conflict. Both timestamps must be timezone-aware and are compared in UTC.
  This preserves identity across PostgreSQL session time zones and distinguishes
  the two instants in a repeated local hour. Measures are validated before
  lossy conversion and compared using their stored double-precision values.
  Equivalent typed rows converge on one event. Different payloads at
  the same ID require operator review. Kafka and PostgreSQL have
  independent commits, so a crash or ambiguous acknowledgement can cause replay.
- The consumer fails closed on poison and terminal failures. Its position
  identifies the record for operator recovery. A manual skip sacrifices that
  record's delivery. PostgreSQL retries are bounded and connections are recreated,
  including after a potentially ambiguous PostgreSQL commit.
- The opt-in KRaft broker is loopback-published with replication factor one.
  Explicit topic setup preserves existing topics and their settings. Kafka
  retention and offset expiry constrain recovery. Persisted live rows have no
  automatic expiry. Throughput requirements, durable quarantine, production
  TLS/authentication, and cross-system reconciliation remain future decisions.

## Phase 6.5 Spark Structured Streaming

- Use Spark's Kafka source with the connector matched to PySpark 3.5.3 and
  Scala 2.12. Run on OpenJDK 17 with one local Spark execution thread. Use the
  assignment topic `telco.activity.raw` and retain the Python Kafka diagnostic.
- Use the Kafka binary columns in `foreachBatch` to reuse exact decimal,
  UTF-8, JSON-field and timezone validation. Stream rows to the driver one
  partition at a time. Begin one READ COMMITTED PostgreSQL transaction per
  micro-batch, with synchronous commit and the existing lock/statement timeouts.
  The shared insert and compare code uses PostgreSQL's primary key to resolve
  races and compares canonical timestamps and stored double-precision values.
- Fail the whole micro-batch on a poison record, conflict or database failure.
  The Spark checkpoint can hold planned offsets for a failed batch. Only a
  successful sink callback permits the Spark batch commit marker. A crash
  between the PostgreSQL and Spark commits permits replay. There is no
  exactly-once guarantee across both systems or across independent data loss.
- Keep the streaming volume separate from historical output and state. Use a
  single query per checkpoint and cap resources through the opt-in Compose
  profile. Use AvailableNow for bounded runs and enable periodic processing
  only with `--follow`. The sink writes to `raw.live_events` and depends on
  its customer foreign key. Gold remains downstream of historical raw.

## Phase 7A hybrid scoring

The Phase 3 assignment review records the required 12 features and the
repository defines the risk and storage contracts. The original PDF was absent
from the Phase 7A workspace. The temporal rules below are repository decisions.

- One repeatable-read PostgreSQL transaction fixes both input visibility and the
  cutoff. Take the database's statement timestamp at the first data statement.
  For UTC cutoff date D, the window is D−29 through D inclusive. Gold must have
  one non-null snapshot S across the relation, S must equal the latest raw
  historical activity date, and S must be within the scoring window. Missing or
  duplicate Gold rows, incompatible feature values, or a mismatch with raw
  profiles or historical aggregates for any requested customer abort the batch.
  Historical average reconciliation uses 1e-9 absolute or 1e-12 relative
  tolerance. Counts, recency and profile values compare exactly.
- Gold owns dates through S inclusive. Read live rows from midnight UTC on S+1
  through the cutoff instant inclusive. The key on `raw.live_events.event_id`
  supplies deduplication. A late arrival after S contributes on the next manual
  run that can see it while its original event time is eligible. Late events
  dated on or before S stay excluded. Future timestamps wait until eligible.
  Ingestion time and the local session timezone have no role in the window.
- Preserve the seven static model features from Gold. Historical averages at S
  use the count of distinct observed historical dates in [S−29, S], global
  across customers. With all of those dates retained, multiply Gold averages
  by that count to recover historical usage and data totals. Use Gold counts
  for support and late payments. When any observed date ages out, sum the
  retained `raw.daily_activity` rows in [D−29, S] to recover the exact surviving
  totals. The Gold materialization alone cannot distinguish the expired dates.
- Add eligible live usage and data totals, then divide each by the combined
  number of distinct retained historical and eligible live dates across all
  customers. This extends Gold's shared observed-day denominator. Several live
  events on one UTC date add one date, and live activity from another customer
  can increase the denominator. Partial cutoff dates count once when observed.
  Calendar gaps add zero dates. Sum support and late-payment flags across both
  sources with no division. All sums use the measures already in the validated
  relations, including usage/data carried by a support or late-payment event.
- Recency is the difference in UTC dates from the most recent eligible live or
  historical activity to D. Historical recency can use a date outside the
  rolling window. Use 30 only as the missing-activity fallback. Raw history
  disambiguates a true historical recency of 30 from the same Gold sentinel.
- Pass exactly the shared 12-feature contract through the current inference
  interface. Use the checksum-verified active model selected after acquiring
  the worker lock. Inference pins that bundle for the entire batch and reloads
  on each invocation. Risk uses Low below 0.30, Medium from 0.30 through values
  below 0.70, and High from 0.70.
- A database-wide advisory lock serializes worker invocations on the same
  database. Busy runs exit without writing. The customer primary key and
  timestamp-guarded upsert protect the latest row. A successful repeat with
  unchanged inputs has the same values and a fresh scoring timestamp. Equal
  or newer stored timestamps, database exceptions, and feature/model failures
  abort the full batch. The only warehouse write is to `serving.predictions`.

## Phase 7B FastAPI serving

- Keep `ModelService`, `ml.artifacts.resolve`, `validate_features` and shared
  feature order as the production contracts. HTTP models reject extra fields and
  coercion of strings/bools; integral floats remain accepted under ML's numeric
  contract. Convert numeric overflow to a validation error. Validation responses
  omit raw inputs and exception contexts, including non-JSON NaN/Infinity values.
- Promote the existing pinned inference libraries to explicit runtime dependencies
  while retaining the ML group, and add FastAPI/Pydantic/Uvicorn to runtime and
  HTTPX to dev. Foundation/Airflow workflow definitions remain unchanged. The
  isolated Airflow environment retains its own constrained dependencies.
- Lazily load the trusted atomic active bundle. A per-process lock serializes
  cache resolution and reload, and every use verifies manifest/file integrity.
  Reuse an unchanged service; load changed manifests through the same compatible
  bundle verifier. Failed resolution/reload returns 503 without stale fallback.
  Loading does not fit, train or change files. Trusted local publication and
  immutability remain prerequisites; checksums are not signatures.
- `/health` reports aggregate readiness of model and stored-prediction reads,
  including a SELECT against the actual required columns. A zero-row limit avoids
  reading customer rows. Probe both dependencies independently, with generic status
  labels and 503 on failure. `/predict` can still operate when PostgreSQL is down;
  stored reads can operate with no model. No separate liveness endpoint is added.
- `/predict` only returns the existing prediction/probability/risk result; it does
  not write PostgreSQL. The original assignment materials are absent. Repository
  notes and the worker's existing storage ownership provide no requirement for an
  API write, so preserve that separation.
- Stored reads select only the five required fields, default to 20 rows, cap at
  100, order by timestamp descending then unique customer ID ascending, and bind
  the limit as a SQL parameter. A read-only connection and bounded statement/lock
  waits enforce storage isolation. Aware timestamp response validation refuses
  malformed rows. Database settings reuse existing environment/password rules.
- Deployment is local loopback only, using the explicit README launch command.
  No service, public interface, authentication scheme or Streamlit work is added.
  Broad exception boundaries at serving dependencies deliberately return generic
  503 responses for corrupt trusted bundles, invalid outputs and database faults;
  programming errors there require local diagnosis. There is no automatic retry.

- Concurrency correction: use one module-level process-wide inference lock across
  all API app caches and model generations. Resolve the model and release its
  cache lock before acquiring the inference lock, so these locks never nest.
  Hold inference exclusion around the complete `ModelService.predict` operation,
  including native threadpool context entry, restoration and exception unwinding.
  Health and stored reads do not acquire it. Synchronous requests within one
  Uvicorn worker can overlap, so worker count alone does not prevent the race.
  Keep `ModelService` unchanged; other in-process users of that service must not
  run concurrent native-limit contexts independently of the API's lock.

## Phase 7C — HTTP-only Streamlit dashboard

`ui/streamlit_app.py` renders two distinct views: current scoring-worker rows and
read-only manual inference. `ui/api_client.py` holds the small testable HTTP,
validation and aggregation boundary, with no backend/model/database imports or
import-time I/O. Category domains and feature names are mirrored from the existing
contracts and tested for equality, avoiding imports of `ml.data` (which imports
data and database dependencies). This is usability and wire-response validation,
not inference or a replacement for FastAPI business validation. Risk/probability
consistency follows the existing stored SQL contract; prediction labels use the
API result rather than assuming a probability threshold.

Streamlit and HTTPX are runtime dependencies in the shared reproducible uv lock;
HTTPX remains in dev too for existing API tests. Foundation's existing locked
sync therefore installs the UI and can execute its tests. Optional Spark, dbt,
Kafka and ML groups and isolated Airflow requirements/workflow remain unchanged.
No service is added to Compose. Loopback/headless configuration disables watcher,
run-on-save and telemetry. There is no auto-refresh, cache, retry or background
worker; a rerun makes one readiness and one latest-results request, plus a POST
only for form submission. Health is informative rather than a global gate because
stored reads do not require a model and inference does not require PostgreSQL.

Only the latest 100 rows contribute to summaries. No population inference,
historical trend or synthetic data is presented as actual stored results. Manual
predictions have no customer ID and never imply persistence. Errors use fixed
messages and discard server bodies. URL credentials/paths/query/fragment are
rejected; HTTPX ignores environment proxies and redirects. Socket operation
limits do not impose an absolute wall-clock response budget or cancel backend
inference. The local unauthenticated setup remains unsuitable for public exposure.

Phase 7C audit correction: API origins are checked with HTTPX as well as the
existing component policy; whitespace and C0/C1 control characters are rejected
before parsing. Invalid URLs yield a fixed configuration error. Stored responses
must contain unique customer IDs; duplicate rows invalidate the response rather
than being silently deduplicated or included in customer metrics.
