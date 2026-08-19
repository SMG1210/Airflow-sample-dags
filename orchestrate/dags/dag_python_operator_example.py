"""Airflow 3.2.2 style DAG using PythonOperator and XCom."""

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def build_list() -> list[int]:
    return [1, 2, 3, 4, 5]


def multiply_list(multiplier: int, **context) -> list[int]:
    values = context["ti"].xcom_pull(task_ids="build_list")
    return [value * multiplier for value in values]


def print_result(**context) -> None:
    values = context["ti"].xcom_pull(task_ids="multiply_list")
    print(f"Final values: {values}")


with DAG(
    dag_id="dag_python_operator_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["airflow-3", "python", "operator", "xcom"],
) as dag:
    start = EmptyOperator(task_id="start")

    t1 = PythonOperator(
        task_id="build_list",
        python_callable=build_list,
    )

    t2 = PythonOperator(
        task_id="multiply_list",
        python_callable=multiply_list,
        op_kwargs={"multiplier": 10},
    )

    t3 = PythonOperator(
        task_id="print_result",
        python_callable=print_result,
    )

    end = EmptyOperator(task_id="end")

    start >> t1 >> t2 >> t3 >> end
