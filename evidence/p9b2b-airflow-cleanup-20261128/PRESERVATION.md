# Local preservation report — submission blocked

Baseline: `cb5e521742bbe70797de438bf322b713067308b4`; local branch `work`.
GitHub default: `feature/phase7c-streamlit`. No branch, index or remote changes.

The cleanup correction and checks are ready for review. Assignment submission is
not ready: both actual DAG executions, their SQL/dbt/model verification and new
Airflow screenshots remain missing because the retained runtime is unavailable.
The four prior uncommitted evidence directories are also unavailable.

Final checks: full locked suite 396 passed / 15 skipped; isolated Airflow 3.2.2
suite 77 passed; Ruff, Black, lock consistency, all six Compose configurations
and whitespace passed. The old synthetic inventory verified 29 entries plus its
manifest hash. New evidence has 24 files including inventory.json.

## Exact proposed staging allowlist

Nothing is staged. Stage only the following exact paths after the user approves
this changed-file set. This list includes this report and the inventory itself.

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
tests/test_airflow_orchestration.py
```

Expected Git state: three modified tracked files and the new evidence directory;
all listed evidence files are untracked. The isolated .venv-airflow installation
is ignored. Original PostgreSQL container/volume and existing evidence untouched.

## Proposed commits

1. `fix(airflow): reconcile slow Docker removal and preserve workload failures`
   Files: README.md, dags/telco_airflow/runner.py,
   tests/test_airflow_orchestration.py.
2. `docs(evidence): preserve cleanup verification and missing-runtime blocker`
   Files: exactly the new evidence files listed above.

No commit, push or merge is authorized for this final file set yet. Final
submission approval is deferred until real DAG execution evidence is complete.
Do not title or describe this package as assignment completion.
