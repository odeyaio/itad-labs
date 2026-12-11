import json
import os
import shutil
import subprocess
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor


def build_models(source_ingested_on: str) -> None:
    project = Path(os.environ.get("PROJECT_ROOT", "/opt/airflow/project")) / "dbt"

    with TemporaryDirectory(prefix="itad-dbt-") as directory:
        work = Path(directory)
        shutil.copyfile(project / "profiles.yml.example", work / "profiles.yml")
        subprocess.run(
            [
                "dbt",
                "build",
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(work),
                "--target-path",
                str(work / "target"),
                "--log-path",
                str(work / "logs"),
                "--vars",
                json.dumps({"source_ingested_on": source_ingested_on}),
            ],
            check=True,
        )


with DAG(
    dag_id="build_nyc311_dbt",
    description="Сборка staging, витрины и метрик NYC 311 с проверками dbt",
    start_date=datetime(2026, 10, 1),
    schedule=None,
    catchup=False,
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
    dbt_build = PythonOperator(
        task_id="dbt_build",
        python_callable=build_models,
        op_kwargs={"source_ingested_on": "{{ ds }}"},
    )

    wait_for_raw >> dbt_build
