# Airflow cleanup correction — runtime blocked

Assignment status: FAIL / incomplete. This package proves a local cleanup fix
and automated verification. It contains no successful Airflow DAG executions.
Baseline HEAD: `cb5e521742bbe70797de438bf322b713067308b4`; local branch `work`.
The tree was clean before editing. GitHub reports the default delivery branch as
`feature/phase7c-streamlit` (see `delivery-branch.json`). No commit or push made.

## Runtime blocker and recovery

The visible rootless VFS engine has no images. Only an exited original PostgreSQL
container and its named volume remain. All four previous uncommitted p9b2b
failure/evidence directories named by the user are absent, as are the previous
Airflow home, metadata and ownership lease. No matching old workload container,
Airflow process or Docker client was observed. These observations do not establish
ownership or quiescence on a different, unavailable engine.

The old DAG pause states and pending operations cannot be established from missing
metadata. No recovery command, lease deletion, container removal, volume operation,
DAG trigger or workload retry was attempted. No images were rebuilt, respecting
the instruction to reuse previously completed images and avoid repeating setup.
Airflow 3.2.2 was installed using verified HTTPS and its published Python 3.12
constraints solely to complete the real DAG import and orchestration checks.
This installation does not recover the old control plane.

| DAG | Run ID | Terminal state |
| --- | --- | --- |
| telco_batch_pipeline | None created | NOT RUN |
| telco_ml_training_pipeline | None created | NOT RUN |

Restore the original execution environment and its retained evidence/images,
or transfer verified images and establish an isolated execution environment,
before claiming assignment completion. The old lease must only be recovered on
its own verified engine and Airflow home with the documented quiescence checks.

## Local correction and verification

Removal uses `TELCO_DOCKER_REMOVAL_TIMEOUT_SECONDS` (default 120; range 1–600).
Metadata limits and workload deadlines remain separate. Cleanup verifies exact
container identity, name, Compose project, engine, token and lease. A removal
timeout permits only bounded read-only reconciliation; uncertain ownership keeps
the lease. Recovery refuses a running container. Workload exceptions remain the
primary failure when cleanup fails; failed cleanup also fails a successful task.

- Full locked Python 3.11 suite: 396 passed, 15 skipped; one dependency warning.
- Focused Python 3.11 suite: 76 passed, one Airflow import skip.
- Isolated Airflow 3.2.2 / Python 3.12 suite: 77 passed; one dependency warning.
- Ruff, Black, lock consistency, six Compose configurations and whitespace: pass.
- Skips retain their real database/Spark/private-data admission gates; see logs.

The final tests include a simulated four-second removal, late and unresolved
removals, identity mismatches, lease changes, separate timeout bounds, exhausted
reconciliation, stopped-only recovery, verified absence and exception preservation.
These are deterministic regression tests, not claims of real Docker removal.

## Reused genuine integration evidence

`../p9b2-a262e179/` is preserved unchanged. Its original 29 inventory entries and
manifest hash verified successfully. Its separate PROVENANCE.md caveats apply.
Previous SQL evidence reports 80 raw customers, 160 historical rows, 80 Gold
feature rows, dbt build 43/43 and tests 40/40. That package also contains Filter,
Wrapper and Embedded selection/training, fixture model metadata/hashes and reload,
Kafka/Spark/PostgreSQL, hybrid predictions, API/UI and replay evidence. These are
historical synthetic results, not new checks or original-data validation.

No fitted-model binary, manifest or database is available here for fresh runtime
validation. No new screenshots were generated because no live DAG run occurred.
The requested four failed-run directories could not be reviewed. A limited scan
of the retained text evidence found no recognizable private key, GitHub token,
AWS access key or credential URL; it is not an exhaustive secret audit.

## Assignment compliance basis

The original Assignment 05 V2 PDF is unavailable in this checkout. Compliance was
assessed against the user's requirements, README and repository implementation;
no direct PDF verification is claimed.

| Required component | Source / proof | Remaining gap |
| --- | --- | --- |
| CSV → Bronze → PySpark Silver → PostgreSQL raw → dbt Gold | spark/batch_etl.py, scripts/, dbt/telco/, prior batch/dbt/SQL transcripts | New successful Batch DAG run |
| Gold → Filter/Wrapper/Embedded → saved model | ml/feature_selection.py, ml/train.py, ml/artifacts.py, prior train/API proof | New successful ML DAG run and artifact verification |
| Kafka telco.activity.raw → real Spark → raw.live_events | kafka_demo/, spark/streaming_processor.py, prior live/replay proof | No repeat requested |
| Hybrid scoring → serving.predictions | workers/scoring_worker.py, prior score/SQL proof | No repeat requested |
| FastAPI + Streamlit | app/main.py, ui/streamlit_app.py, prior API/UI transcripts/screenshots | No repeat requested |
| Two Airflow DAGs | dags/01_batch_pipeline.py, dags/02_ml_training_pipeline.py, 77 passing orchestration tests | Actual run IDs/SUCCESS evidence |
| Dockerfiles, six Compose configs, uv.lock, tests/CI/README | Repository files and captured checks | Runtime images unavailable |
| Evidence and GitHub submission | Prior package plus this correction package; private repository URL below | Final approved preservation and submission |

Repository: https://github.com/Ibraheim11/telco-hybrid-platform/tree/feature/phase7c-streamlit
This is the existing delivery URL; it does not yet contain these local changes.

## Capture and integrity

Each check JSON records actual command arguments, cwd, UTC start/end, exit code
and merged output. Times come from the executing system clock. No secrets or
credential environment dumps were captured. Compose used public validation-only
placeholder credentials. `collector-source.txt`, `preflight-source.txt` and
`prior-evidence-validator-source.txt` preserve the exact /tmp capture sources.
The connector receipt explicitly identifies its copied selected fields.

`inventory.json` hashes every other regular file in this directory, excluding
itself to avoid a recursive digest. The exact proposed staging list is in
PRESERVATION.md. No evidence from this package establishes DAG success.
