from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

with DAG(
    dag_id="build_nyc311_dbt",
    description="Сборка staging, витрины и метрик NYC 311 с проверками dbt",
    start_date=datetime(2026, 10, 14),
    end_date=datetime(2026, 10, 14),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["lab-08", "dbt", "nyc311"],
) as dag:
    wait_for_raw = ExternalTaskSensor(
        task_id="wait_for_raw",
        external_dag_id="ingest_raw",
        allowed_states=["success"],
        failed_states=["failed"],
        check_existence=True,
        poke_interval=10,
        timeout=1200,
        mode="reschedule",
        deferrable=False,
    )
    # BashOperator создаёт временный каталог для профиля и артефактов dbt.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="""
            set -eu
            cp "$PROJECT_ROOT/dbt/profiles.yml.example" profiles.yml
            dbt build --no-use-colors \
                --project-dir "$PROJECT_ROOT/dbt" --profiles-dir "$PWD" \
                --target-path "$PWD/target" --log-path "$PWD/logs" \
                --vars '{"source_ingested_on": "{{ ds }}"}'
        """,
    )

    wait_for_raw >> dbt_build
