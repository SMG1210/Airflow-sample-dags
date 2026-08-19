"""Airflow 3.2.2 style DAG calling external Python scripts."""

from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

ROOT_DIR = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT_DIR / "python_scripts"
PRINT_CONTEXT_SCRIPT = SCRIPTS_DIR / "print_context.py"
GENERATE_NUMBERS_SCRIPT = SCRIPTS_DIR / "generate_numbers.py"


def run_generate_script() -> None:
    # Airflow worker executes this callable; keep imports local for faster DAG parse.
    import subprocess

    command = ["python", str(GENERATE_NUMBERS_SCRIPT), "--count", "6"]
    subprocess.run(command, check=True)


with DAG(
    dag_id="dag_external_python_script_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["airflow-3", "external-script", "bash", "python"],
) as dag:
    start = EmptyOperator(task_id="start")

    run_context_script = BashOperator(
        task_id="run_context_script",
        bash_command=(
            f'python "{PRINT_CONTEXT_SCRIPT}" '
            '--label "airflow_run_{{ ds_nodash }}"'
        ),
    )

    run_generate_numbers = PythonOperator(
        task_id="run_generate_numbers",
        python_callable=run_generate_script,
    )

    end = EmptyOperator(task_id="end")

    start >> run_context_script >> run_generate_numbers >> end
