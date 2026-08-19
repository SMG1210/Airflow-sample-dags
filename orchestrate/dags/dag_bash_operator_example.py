"""Airflow 3.2.2 style DAG using BashOperator."""

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="dag_bash_operator_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["airflow-3", "bash", "operator"],
) as dag:
    start = EmptyOperator(task_id="start")

    print_date = BashOperator(
        task_id="print_date",
        bash_command="date",
    )

    templated_echo = BashOperator(
        task_id="templated_echo",
        bash_command='echo "Running for logical date: {{ ds }}"',
    )

    end = EmptyOperator(task_id="end")

    start >> print_date >> templated_echo >> end
