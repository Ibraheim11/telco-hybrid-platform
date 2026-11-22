# Phase 1 decisions and open contracts

Authoritative source: Assignment 05 V2, eight pages, and the original starter ZIP.
Pages 3-4 define directories; pages 5-6 define contracts; page 7 defines phase gates.
The ZIP has no separate architecture image; page 2 provides the architecture flow.

## Foundation decisions

- Python is restricted to 3.11, with 3.11.18 selected in .python-version.
  No runtime Python dependencies yet. Development tools are locked with uv.
  NumPy, PySpark, Kafka, Airflow, dbt, FastAPI and ML packages wait for their phases.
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

## Deferred decisions before feature implementation

- Fix a reproducible historical snapshot (candidate: maximum supplied date),
  rather than using the wall clock; decide whether windows include the snapshot day.
- Daily average denominator: observed calendar days versus active days. Prefer
  calendar days for daily features, but document and test before implementing.
- The 30-day feature names are mandatory despite 12 days of supplied history.
  Use available records within a 30-day window and disclose incomplete coverage;
  never fabricate missing activity. Alternative: acquire additional instructor data.
- Define live window, scoring time and how recent activity updates Gold averages
  without double counting. Preserve helpers if needed. No merge formula is assumed yet.
- Choose evaluation metrics, split/selection strategy, binary prediction threshold
  and unspecified API response shapes in the ML/API phases.
- Use staged batch/training/live service groups on the 8 GB host. Real Kafka and
  Spark Structured Streaming remain required; no substitutes are planned.
