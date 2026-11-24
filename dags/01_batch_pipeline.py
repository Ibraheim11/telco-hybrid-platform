"""Build and validate Gold from the supplied historical dataset."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from telco_airflow.runner import batch_pipeline

with DAG(
    dag_id="telco_batch_pipeline",
    description="Reprocess the supplied dataset and validate Gold",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 24, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=90),
    tags=["telco", "batch"],
) as dag:
    PythonOperator(
        task_id="load_and_validate_gold",
        python_callable=batch_pipeline,
        execution_timeout=timedelta(minutes=85),
        retries=0,
        do_xcom_push=False,
    )
