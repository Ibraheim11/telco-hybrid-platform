# Source from Bash before starting local Airflow processes.
# Requires AIRFLOW_METADATA_PASSWORD (raw) and AIRFLOW__API_AUTH__JWT_SECRET.
telco_airflow_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P) || return 1
: "${AIRFLOW_METADATA_PASSWORD:?Export AIRFLOW_METADATA_PASSWORD}"
: "${AIRFLOW__API_AUTH__JWT_SECRET:?Export a shared Airflow JWT secret}"
export AIRFLOW_METADATA_PASSWORD AIRFLOW__API_AUTH__JWT_SECRET
telco_airflow_password=$(python -c 'import os, urllib.parse; print(urllib.parse.quote(os.environ["AIRFLOW_METADATA_PASSWORD"], safe=""))') || return 1
export AIRFLOW_HOME="$telco_airflow_root/runtime/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$telco_airflow_root/dags"
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:${telco_airflow_password}@127.0.0.1:${AIRFLOW_METADATA_PORT:-5434}/airflow"
export AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE=2
export AIRFLOW__DATABASE__SQL_ALCHEMY_MAX_OVERFLOW=1
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__WORKERS=1
export AIRFLOW__API__BASE_URL=http://127.0.0.1:8080
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="$AIRFLOW__API__BASE_URL/execution/"
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=False
unset telco_airflow_root telco_airflow_password
