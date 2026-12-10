from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="posts_pipeline",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "batch_id": Param("batch_001", type="string", enum=["batch_001", "batch_002"]),
        "simulate_quality_failure": Param(False, type="boolean"),
    },
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=["hse", "hw_2", "dbt", "scd2"],
    doc_md="STG → dbt ODS + SCD2 → проверки → фиксация пакета. batch_id фиксирует вход.",
) as dag:
    task_env = {
        "BATCH_ID": "{{ params.batch_id }}",
        "RUN_ID": "{{ run_id }}",
    }

    load_stg = BashOperator(
        task_id="load_stg",
        bash_command="/opt/dbt-venv/bin/python /opt/airflow/src/pipeline.py load \"$BATCH_ID\" --run-id \"$RUN_ID\"",
        env=task_env,
        append_env=True,
        skip_on_exit_code=None,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="/opt/dbt-venv/bin/dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt",
        env=task_env,
        append_env=True,
        skip_on_exit_code=None,
    )

    quality_check = BashOperator(
        task_id="quality_check",
        bash_command=(
            "/opt/dbt-venv/bin/python /opt/airflow/src/pipeline.py quality "
            "{% if params.simulate_quality_failure %}--simulate-failure{% endif %}"
        ),
        env=task_env,
        append_env=True,
        skip_on_exit_code=None,
        retries=0,
    )

    mark_complete = BashOperator(
        task_id="mark_complete",
        bash_command="/opt/dbt-venv/bin/python /opt/airflow/src/pipeline.py complete \"$BATCH_ID\"",
        env=task_env,
        append_env=True,
        skip_on_exit_code=None,
    )

    load_stg >> dbt_build >> quality_check >> mark_complete
