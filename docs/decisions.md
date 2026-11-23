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

- Define live window, scoring time and how recent activity updates Gold averages
  without double counting. Preserve helpers if needed. No merge formula is assumed yet.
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
