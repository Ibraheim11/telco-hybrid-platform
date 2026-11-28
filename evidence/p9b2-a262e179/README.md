# Phase 9B.2A genuine synthetic evidence

Commit: 972d7c29d4a66435e829cc6d7a01bd399fa9b219. Executed 2026-11-28 UTC.
Project: p9b2-a262e179. All customers/events/model outputs here are synthetic.
80 profiles (20 positive/60 negative), two historical dates, 160 events.
No original instructor data or original fitted model was used.

PASS: real Spark batch, unchanged Bronze checksums, PostgreSQL 80/160,
replay zero inserts, dbt build 43/43 and tests 40/40, train-fold selection,
fixture model publication/reload, real Kafka to Spark to PostgreSQL, duplicate
replay and checkpoint restart (one event row), worker latest-row replacement,
real FastAPI three routes, Streamlit AppTest plus browser screenshots.
Fixture metrics of 1.0 reflect deliberately simple synthetic labels; they do
not establish original-data or production predictive quality.

Each command transcript (.txt) includes exact command, cwd, UTC start/end,
commit, scope, actual output, exit status and sampled total cgroup memory.
Failed attempts are retained: initial Spark Ivy cache failure and initial
external verification harness PYTHONPATH omission. Corrected retries passed.
Historical AppTest initially clicked the wrong button; api-ui-live.txt contains
the corrected labeled submission and actual displayed metrics.
The .py files and fixture-recipe.txt preserve the executed auxiliary procedures;
the approved application source was not edited. Recreate private settings locally;
never publish /tmp/phase9b2-state.json, which contains credentials.

Screenshots: streamlit-stored.jpg shows real readiness/stored-score metrics;
streamlit-manual.jpg shows all twelve default form inputs and the measured
87.8% High manual fixture-model response. Browser commands were createBrowserTab
http://127.0.0.1:28501, inspect, screenshot, select On-demand prediction,
click Predict churn, inspect result, scroll and screenshot. Screenshot provenance
is recorded in inventory.json. They do not show Airflow.

OPEN: both actual Airflow DAG executions and run IDs; their workload images
are not built. Root Docker image build/runtime remains NOT VERIFIED because
container package installation has unresolved HTTPS trust. No TLS bypass was
used. Host Python/Maven downloads used verified TLS. Host Java 21 executed Spark;
this is not verification of the documented Java 17 containers.

Resource warning: sampled total cgroup usage approached 8 GiB during setup,
including image/package caches and overlapping setup activity; memory.max events
occurred, but oom and oom_kill remained zero. Do not claim generous headroom or
strictly sequential execution throughout. Later live workloads were sequential.
Kafka/PostgreSQL stopped safely; named volumes and host checkpoint retained.
API/UI foreground equivalents terminated. Existing original volume untouched.
No commit, staging, push, PR or merge occurred.
