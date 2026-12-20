from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig

from custom_utils.ingest import main as ingest_source_to_raw

DBT_PROJECT_DIR = "/opt/airflow/dbt/test_kumparan"
DBT_EXECUTABLE = "/home/airflow/.local/bin/dbt"

profile_config = ProfileConfig(
    profile_name="test_kumparan",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_DIR}/profiles.yml",
)

default_args = {
    "owner": "Data Engineer",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=5),
}

with DAG(
    dag_id="kumparan_articles",
    description="Data pipeline for articles analytics",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Jakarta"),
    catchup=False,
    default_args=default_args,
    tags=["kumparan", "articles", "etl"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_source_to_raw",
        python_callable=ingest_source_to_raw,
    )
    
    transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=ProjectConfig(DBT_PROJECT_DIR),
        profile_config=profile_config,
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
    )

    ingest >> transform