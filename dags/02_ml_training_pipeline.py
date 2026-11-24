"""Validate Gold and explicitly train a candidate for publication."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from telco_airflow.runner import ml_pipeline

with DAG(
    dag_id="telco_ml_training_pipeline",
    description="Validate Gold and run the existing ML publisher on demand",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 24, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=45),
    tags=["telco", "ml"],
) as dag:
    PythonOperator(
        task_id="validate_gold_and_train",
        python_callable=ml_pipeline,
        execution_timeout=timedelta(minutes=40),
        retries=0,
        do_xcom_push=False,
    )
