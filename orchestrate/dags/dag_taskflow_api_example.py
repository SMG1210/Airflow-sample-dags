"""Airflow 3.2.2 style DAG using TaskFlow API decorators."""

import pendulum
from airflow.sdk import dag, task


@dag(
    dag_id="dag_taskflow_api_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["airflow-3", "taskflow", "decorators"],
)
def taskflow_pipeline():
    @task
    def extract() -> list[int]:
        return [5, 10, 15]

    @task
    def transform(values: list[int]) -> list[int]:
        return [value + 1 for value in values]

    @task
    def load(values: list[int]) -> None:
        print(f"Loaded values: {values}")

    load(transform(extract()))


dag_taskflow_api_example = taskflow_pipeline()
