# Acceptance evidence manifest

No integration screenshots or results are supplied by Phase 9B.1. All captures
below remain missing pending Phase 9B.2. Historical reports are not new runs.

- Successful daily batch DAG and separately triggered ML DAG.
- dbt build/test results, Gold schema, counts and reconciliation queries.
- Kafka acknowledgement and actual Spark query completion; stored live event.
- Fitted model, metrics/selection summaries and immutable bundle hashes.
- Hybrid worker execution, eligible event provenance and stored score query.
- FastAPI health/predict/recent responses and Streamlit stored/manual views.
- Batch replay and event/checkpoint restart assertions.

For each capture record commit SHA, command, timestamp/timezone, exit status,
fixture/source scope, model version/hash and what the artifact proves. Record
failures and skips. Label synthetic integration separately from original-model
inference and original-data execution. Never infer full-data success from subsets.

Keep only reviewed small text outputs and synthetic screenshots in Git. Remove
secrets, environment dumps and private customer identifiers. Keep instructor
PDF/ZIP/CSVs, model binaries and checkpoints in approved private storage. Link
historical CI explicitly; do not invent local capture paths before files exist.

## Phase 9B.1 correction verification

Local locked suite: 340 passed, 15 skipped, 0 failed, 0 deselected; focused
Kafka/Spark contracts: 77 passed, 1 skipped. These suites overlap. Default
installation without streaming: collection succeeds; compatibility checks report
7 passed and 17 optional Kafka skips. Topic tests use mocks, not real brokers.
Compose rendered environments agree for the default and an explicit override.
Ruff, Black, lock consistency and six Compose validations passed.

Root API image build was attempted. The initial context omission was corrected
with Dockerfile.dockerignore. The retry failed at package installation because
the container did not trust the environment's HTTPS certificate chain. Successful
image build/runtime remains NOT VERIFIED; certificate verification was retained.
No new integration captures, original-model inference or original-data runs exist.
