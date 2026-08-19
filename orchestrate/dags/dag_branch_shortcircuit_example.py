"""Airflow 3.2.2 style DAG using BranchPythonOperator and ShortCircuitOperator."""

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, ShortCircuitOperator
from airflow.sdk import DAG


def choose_branch(**context) -> str:
    weekday = context["logical_date"].weekday()
    return "run_weekday" if weekday < 5 else "run_weekend"


def should_run_optional(**context) -> bool:
    day = context["logical_date"].day
    return day % 2 == 0


with DAG(
    dag_id="dag_branch_shortcircuit_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["airflow-3", "branch", "shortcircuit"],
) as dag:
    start = EmptyOperator(task_id="start")

    branch = BranchPythonOperator(
        task_id="select_path",
        python_callable=choose_branch,
    )

    run_weekday = BashOperator(
        task_id="run_weekday",
        bash_command='echo "Weekday path for {{ ds }}"',
    )

    run_weekend = BashOperator(
        task_id="run_weekend",
        bash_command='echo "Weekend path for {{ ds }}"',
    )

    merge = EmptyOperator(
        task_id="merge_paths",
        trigger_rule="none_failed_min_one_success",
    )

    optional_gate = ShortCircuitOperator(
        task_id="optional_gate",
        python_callable=should_run_optional,
    )

    optional_task = BashOperator(
        task_id="optional_task",
        bash_command='echo "Optional task executed on even day."',
    )

    end = EmptyOperator(task_id="end")

    start >> branch
    branch >> [run_weekday, run_weekend]
    [run_weekday, run_weekend] >> merge >> optional_gate >> optional_task >> end
