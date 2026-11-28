# Final combined preservation report

Ready for approval: YES, for the requested synthetic delivery.
HEAD: cb5e521742bbe70797de438bf322b713067308b4; local branch: work.
Delivery/default branch: feature/phase7c-streamlit. Nothing staged or published.

Both real scheduler/LocalExecutor DAG runs and tasks succeeded on attempt 1:
- telco_batch_pipeline / batch-delivery-290f9141
- telco_ml_training_pipeline / ml-delivery-290f9141

SQL, Bronze/Silver hashes, dbt 43/40, three selection methods, model manifest
hashes and reload/inference passed. Locked suite 396 passed / 15 skipped;
isolated Airflow suite 77 passed. All required quality/config checks passed.
New Airflow screenshots could not be captured; previous genuine UI screenshots
are reused. Original PDF/data/model verification is not claimed.

The existing 27 changes were preserved byte for byte. New evidence contains
152 files. Combined exact allowlist: 179 files (3 tracked edits,
24 earlier untracked evidence files, 152 new untracked evidence files).
All existing committed evidence and runtime volumes remain intact.

## Exact staging allowlist

Approve precisely these paths. No glob expansion or ignored runtime/model files.

```
README.md
dags/telco_airflow/runner.py
evidence/p9b2b-airflow-cleanup-20261128/PRESERVATION.md
evidence/p9b2b-airflow-cleanup-20261128/README.md
evidence/p9b2b-airflow-cleanup-20261128/airflow-install.json
evidence/p9b2b-airflow-cleanup-20261128/airflow-tests.json
evidence/p9b2b-airflow-cleanup-20261128/black.json
evidence/p9b2b-airflow-cleanup-20261128/collector-source.txt
evidence/p9b2b-airflow-cleanup-20261128/compose-airflow.json
evidence/p9b2b-airflow-cleanup-20261128/compose-base.json
evidence/p9b2b-airflow-cleanup-20261128/compose-batch.json
evidence/p9b2b-airflow-cleanup-20261128/compose-dbt.json
evidence/p9b2b-airflow-cleanup-20261128/compose-ml.json
evidence/p9b2b-airflow-cleanup-20261128/compose-streaming.json
evidence/p9b2b-airflow-cleanup-20261128/delivery-branch.json
evidence/p9b2b-airflow-cleanup-20261128/focused-tests.json
evidence/p9b2b-airflow-cleanup-20261128/full-tests.json
evidence/p9b2b-airflow-cleanup-20261128/inventory.json
evidence/p9b2b-airflow-cleanup-20261128/lock.json
evidence/p9b2b-airflow-cleanup-20261128/preflight-source.txt
evidence/p9b2b-airflow-cleanup-20261128/prior-evidence-validation.json
evidence/p9b2b-airflow-cleanup-20261128/prior-evidence-validator-source.txt
evidence/p9b2b-airflow-cleanup-20261128/ruff.json
evidence/p9b2b-airflow-cleanup-20261128/runtime-preflight.json
evidence/p9b2b-airflow-cleanup-20261128/source-state.json
evidence/p9b2b-airflow-cleanup-20261128/whitespace.json
evidence/p9b2c-airflow-delivery-290f9141/PRESERVATION.md
evidence/p9b2c-airflow-delivery-290f9141/README.md
evidence/p9b2c-airflow-delivery-290f9141/airflow-api.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-processor.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-quiescence.json
evidence/p9b2c-airflow-delivery-290f9141/airflow-quiescence.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-scheduler.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-state-query-source.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-stop-verified-command.json
evidence/p9b2c-airflow-delivery-290f9141/airflow-stop-verified-command.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-stop.json
evidence/p9b2c-airflow-delivery-290f9141/airflow-stop.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-tests-clean-env.json
evidence/p9b2c-airflow-delivery-290f9141/airflow-tests-clean-env.txt
evidence/p9b2c-airflow-delivery-290f9141/airflow-tests.json
evidence/p9b2c-airflow-delivery-290f9141/airflow-tests.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-pause.json
evidence/p9b2c-airflow-delivery-290f9141/batch-pause.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-task-log.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-terminal.json
evidence/p9b2c-airflow-delivery-290f9141/batch-terminal.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-trigger.json
evidence/p9b2c-airflow-delivery-290f9141/batch-trigger.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-unpause.json
evidence/p9b2c-airflow-delivery-290f9141/batch-unpause.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-verification.json
evidence/p9b2c-airflow-delivery-290f9141/batch-verification.txt
evidence/p9b2c-airflow-delivery-290f9141/batch-workload-output.txt
evidence/p9b2c-airflow-delivery-290f9141/black.json
evidence/p9b2c-airflow-delivery-290f9141/black.txt
evidence/p9b2c-airflow-delivery-290f9141/build-Dockerfile.batch-readable-ca.txt
evidence/p9b2c-airflow-delivery-290f9141/build-Dockerfile.batch.txt
evidence/p9b2c-airflow-delivery-290f9141/build-Dockerfile.dbt-readable-ca.txt
evidence/p9b2c-airflow-delivery-290f9141/build-Dockerfile.dbt.txt
evidence/p9b2c-airflow-delivery-290f9141/build-Dockerfile.ml-readable-ca.txt
evidence/p9b2c-airflow-delivery-290f9141/build-Dockerfile.ml.txt
evidence/p9b2c-airflow-delivery-290f9141/build-batch-proxy-resolved.json
evidence/p9b2c-airflow-delivery-290f9141/build-batch-proxy-resolved.txt
evidence/p9b2c-airflow-delivery-290f9141/build-batch-trusted.json
evidence/p9b2c-airflow-delivery-290f9141/build-batch-trusted.txt
evidence/p9b2c-airflow-delivery-290f9141/build-batch.json
evidence/p9b2c-airflow-delivery-290f9141/build-batch.txt
evidence/p9b2c-airflow-delivery-290f9141/build-dbt-trusted.json
evidence/p9b2c-airflow-delivery-290f9141/build-dbt-trusted.txt
evidence/p9b2c-airflow-delivery-290f9141/build-ml-trusted.json
evidence/p9b2c-airflow-delivery-290f9141/build-ml-trusted.txt
evidence/p9b2c-airflow-delivery-290f9141/command-collector-final-source.txt
evidence/p9b2c-airflow-delivery-290f9141/command-collector-source.txt
evidence/p9b2c-airflow-delivery-290f9141/compose-airflow.json
evidence/p9b2c-airflow-delivery-290f9141/compose-airflow.txt
evidence/p9b2c-airflow-delivery-290f9141/compose-base.json
evidence/p9b2c-airflow-delivery-290f9141/compose-base.txt
evidence/p9b2c-airflow-delivery-290f9141/compose-batch.json
evidence/p9b2c-airflow-delivery-290f9141/compose-batch.txt
evidence/p9b2c-airflow-delivery-290f9141/compose-dbt.json
evidence/p9b2c-airflow-delivery-290f9141/compose-dbt.txt
evidence/p9b2c-airflow-delivery-290f9141/compose-ml.json
evidence/p9b2c-airflow-delivery-290f9141/compose-ml.txt
evidence/p9b2c-airflow-delivery-290f9141/compose-streaming.json
evidence/p9b2c-airflow-delivery-290f9141/compose-streaming.txt
evidence/p9b2c-airflow-delivery-290f9141/control-process-final-source.txt
evidence/p9b2c-airflow-delivery-290f9141/control-process-source.txt
evidence/p9b2c-airflow-delivery-290f9141/data-init.json
evidence/p9b2c-airflow-delivery-290f9141/data-init.txt
evidence/p9b2c-airflow-delivery-290f9141/data-start.json
evidence/p9b2c-airflow-delivery-290f9141/data-start.txt
evidence/p9b2c-airflow-delivery-290f9141/data-stop.json
evidence/p9b2c-airflow-delivery-290f9141/data-stop.txt
evidence/p9b2c-airflow-delivery-290f9141/dbt-run-results.json
evidence/p9b2c-airflow-delivery-290f9141/delivery-branch.json
evidence/p9b2c-airflow-delivery-290f9141/execution-preflight-cache-accounted.json
evidence/p9b2c-airflow-delivery-290f9141/execution-preflight-cache-accounted.txt
evidence/p9b2c-airflow-delivery-290f9141/execution-preflight-source.txt
evidence/p9b2c-airflow-delivery-290f9141/execution-preflight.json
evidence/p9b2c-airflow-delivery-290f9141/execution-preflight.txt
evidence/p9b2c-airflow-delivery-290f9141/execution-summary.json
evidence/p9b2c-airflow-delivery-290f9141/final-airflow-state.json
evidence/p9b2c-airflow-delivery-290f9141/final-airflow-state.txt
evidence/p9b2c-airflow-delivery-290f9141/finalizer-source.txt
evidence/p9b2c-airflow-delivery-290f9141/fixture-feature-selection.json
evidence/p9b2c-airflow-delivery-290f9141/fixture-model-manifest.json
evidence/p9b2c-airflow-delivery-290f9141/fixture-model-metrics.json
evidence/p9b2c-airflow-delivery-290f9141/fixture-setup-source.txt
evidence/p9b2c-airflow-delivery-290f9141/full-tests-clean-env.json
evidence/p9b2c-airflow-delivery-290f9141/full-tests-clean-env.txt
evidence/p9b2c-airflow-delivery-290f9141/full-tests.json
evidence/p9b2c-airflow-delivery-290f9141/full-tests.txt
evidence/p9b2c-airflow-delivery-290f9141/image-identities.json
evidence/p9b2c-airflow-delivery-290f9141/image-identities.txt
evidence/p9b2c-airflow-delivery-290f9141/initial-airflow-state.json
evidence/p9b2c-airflow-delivery-290f9141/initial-airflow-state.txt
evidence/p9b2c-airflow-delivery-290f9141/integrity-validation.json
evidence/p9b2c-airflow-delivery-290f9141/integrity-validator-source.txt
evidence/p9b2c-airflow-delivery-290f9141/inventory.json
evidence/p9b2c-airflow-delivery-290f9141/lock.json
evidence/p9b2c-airflow-delivery-290f9141/lock.txt
evidence/p9b2c-airflow-delivery-290f9141/metadata-migrate.json
evidence/p9b2c-airflow-delivery-290f9141/metadata-migrate.txt
evidence/p9b2c-airflow-delivery-290f9141/metadata-start.json
evidence/p9b2c-airflow-delivery-290f9141/metadata-start.txt
evidence/p9b2c-airflow-delivery-290f9141/metadata-stop.json
evidence/p9b2c-airflow-delivery-290f9141/metadata-stop.txt
evidence/p9b2c-airflow-delivery-290f9141/ml-pause.json
evidence/p9b2c-airflow-delivery-290f9141/ml-pause.txt
evidence/p9b2c-airflow-delivery-290f9141/ml-task-log.txt
evidence/p9b2c-airflow-delivery-290f9141/ml-terminal.json
evidence/p9b2c-airflow-delivery-290f9141/ml-terminal.txt
evidence/p9b2c-airflow-delivery-290f9141/ml-trigger.json
evidence/p9b2c-airflow-delivery-290f9141/ml-trigger.txt
evidence/p9b2c-airflow-delivery-290f9141/ml-unpause.json
evidence/p9b2c-airflow-delivery-290f9141/ml-unpause.txt
evidence/p9b2c-airflow-delivery-290f9141/ml-verification.json
evidence/p9b2c-airflow-delivery-290f9141/ml-verification.txt
evidence/p9b2c-airflow-delivery-290f9141/preserved-inputs.json
evidence/p9b2c-airflow-delivery-290f9141/registered-dags.json
evidence/p9b2c-airflow-delivery-290f9141/registered-dags.txt
evidence/p9b2c-airflow-delivery-290f9141/ruff.json
evidence/p9b2c-airflow-delivery-290f9141/ruff.txt
evidence/p9b2c-airflow-delivery-290f9141/runtime-docker-compose.airflow.yml.txt
evidence/p9b2c-airflow-delivery-290f9141/runtime-docker-compose.batch.yml.txt
evidence/p9b2c-airflow-delivery-290f9141/runtime-docker-compose.dbt.yml.txt
evidence/p9b2c-airflow-delivery-290f9141/runtime-docker-compose.ml.yml.txt
evidence/p9b2c-airflow-delivery-290f9141/runtime-docker-compose.yml.txt
evidence/p9b2c-airflow-delivery-290f9141/shutdown-verification-source.txt
evidence/p9b2c-airflow-delivery-290f9141/silver-completed.json
evidence/p9b2c-airflow-delivery-290f9141/start-api.json
evidence/p9b2c-airflow-delivery-290f9141/start-api.txt
evidence/p9b2c-airflow-delivery-290f9141/start-processor.json
evidence/p9b2c-airflow-delivery-290f9141/start-processor.txt
evidence/p9b2c-airflow-delivery-290f9141/start-scheduler.json
evidence/p9b2c-airflow-delivery-290f9141/start-scheduler.txt
evidence/p9b2c-airflow-delivery-290f9141/synthetic-activity_2026-11-26.csv
evidence/p9b2c-airflow-delivery-290f9141/synthetic-activity_2026-11-27.csv
evidence/p9b2c-airflow-delivery-290f9141/synthetic-customer_profiles.csv
evidence/p9b2c-airflow-delivery-290f9141/test-environment.json
evidence/p9b2c-airflow-delivery-290f9141/ui-authenticated-inspect-rendered.json
evidence/p9b2c-airflow-delivery-290f9141/ui-authenticated-inspect-rendered.txt
evidence/p9b2c-airflow-delivery-290f9141/ui-authenticated-inspect.json
evidence/p9b2c-airflow-delivery-290f9141/ui-authenticated-inspect.txt
evidence/p9b2c-airflow-delivery-290f9141/ui-capture-source.txt
evidence/p9b2c-airflow-delivery-290f9141/ui-dags-capture.json
evidence/p9b2c-airflow-delivery-290f9141/ui-dags-capture.txt
evidence/p9b2c-airflow-delivery-290f9141/ui-dags-render-inspect.json
evidence/p9b2c-airflow-delivery-290f9141/ui-dags-render-inspect.txt
evidence/p9b2c-airflow-delivery-290f9141/ui-inspect-system-chromium.json
evidence/p9b2c-airflow-delivery-290f9141/ui-inspect-system-chromium.txt
evidence/p9b2c-airflow-delivery-290f9141/ui-inspect.json
evidence/p9b2c-airflow-delivery-290f9141/ui-inspect.txt
evidence/p9b2c-airflow-delivery-290f9141/verification-final-source.txt
evidence/p9b2c-airflow-delivery-290f9141/verification-source.txt
evidence/p9b2c-airflow-delivery-290f9141/whitespace.json
evidence/p9b2c-airflow-delivery-290f9141/whitespace.txt
tests/test_airflow_orchestration.py
```

## Minimum proposed commit

One commit containing exactly the allowlist above:
`fix(airflow): handle slow cleanup and verify both fixture DAGs`

The commit should explain the bounded removal/reconciliation and exception fix,
77 orchestration checks, real successful Batch/ML run IDs, verified synthetic
SQL/model outputs, retained failure records and screenshot/PDF limitations.

After explicit approval, preserve this set in the delivery workflow and push only
the approved commit to feature/phase7c-streamlit. No merge is required by this
report. Do not infer permission to overwrite a newer remote branch head.

## Preserved runtime (excluded from Git)

Fixture checkout, Bronze/Silver, model binaries and runtime logs:
/workspace/telco-hybrid-platform/runtime/delivery-290f9141/checkout

Docker volumes: delivery-290f9141_postgres_data and
 delivery-290f9141_airflow_metadata; both database containers stopped with exit 0.
Private runtime credentials: /tmp/telco-delivery-state.json (mode 0600; excluded).
No old container, volume, checkpoint or trusted-model artifact was deleted.
