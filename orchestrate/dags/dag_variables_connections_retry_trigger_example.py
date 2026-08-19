"""Airflow 3.2.2 style DAG demonstrating Variables, Connections, retries, and trigger rules."""

from datetime import timedelta

import pendulum
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def read_variables() -> dict:
    config = {
        "env_name": Variable.get("demo_env_name", default_var="dev"),
        "api_base_url": Variable.get(
            "demo_api_base_url", default_var="https://api.example.local"
        ),
        "feature_flag": Variable.get("demo_feature_flag", default_var="true"),
    }
    print(f"Loaded variables: {config}")
    return config


def read_connection() -> dict:
    conn_id = "demo_http_conn"
    try:
        conn = BaseHook.get_connection(conn_id)
        details = {
            "conn_id": conn.conn_id,
            "host": conn.host,
            "schema": conn.schema,
            "port": conn.port,
            "login": conn.login,
        }
        print(f"Loaded connection {conn_id}: {details}")
        return details
    except Exception as exc:
        fallback = {
            "conn_id": conn_id,
            "host": "not-found",
            "error": str(exc),
        }
        print(f"Connection not found, using fallback: {fallback}")
        return fallback


def unstable_step(**context) -> None:
    try_number = context["ti"].try_number
    # Fail first two attempts to demonstrate retries, then succeed.
    if try_number < 3:
        raise RuntimeError(f"Intentional retry demo failure at try_number={try_number}")
    print(f"Succeeded on try_number={try_number}")


def summarize_context(**context) -> None:
    variables_payload = context["ti"].xcom_pull(task_ids="fetch_variables")
    connection_payload = context["ti"].xcom_pull(task_ids="fetch_connection")
    print(f"Summary variables: {variables_payload}")
    print(f"Summary connection: {connection_payload}")


with DAG(
    dag_id="dag_variables_connections_retry_trigger_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["airflow-3", "variables", "connections", "retries", "trigger-rule"],
) as dag:
    start = EmptyOperator(task_id="start")

    fetch_variables = PythonOperator(
        task_id="fetch_variables",
        python_callable=read_variables,
    )

    fetch_connection = PythonOperator(
        task_id="fetch_connection",
        python_callable=read_connection,
    )

    echo_runtime = BashOperator(
        task_id="echo_runtime",
        bash_command='echo "Runtime for {{ ds }} in env {{ var.value.demo_env_name | default(\'dev\') }}"',
    )

    retry_demo = PythonOperator(
        task_id="retry_demo",
        python_callable=unstable_step,
        retries=3,
        retry_delay=timedelta(minutes=1),
    )

    summarize = PythonOperator(
        task_id="summarize",
        python_callable=summarize_context,
        trigger_rule="all_done",
    )

    downstream_success_only = BashOperator(
        task_id="downstream_success_only",
        bash_command='echo "Runs only when upstream succeeded"',
        trigger_rule="all_success",
    )

    downstream_if_any_success = EmptyOperator(
        task_id="downstream_if_any_success",
        trigger_rule="none_failed_min_one_success",
    )

    final_audit = BashOperator(
        task_id="final_audit",
        bash_command='echo "Final audit for run {{ run_id }}"',
        trigger_rule="all_done",
    )

    finish = EmptyOperator(task_id="finish", trigger_rule="all_done")

    start >> [fetch_variables, fetch_connection]
    [fetch_variables, fetch_connection] >> echo_runtime >> retry_demo
    [retry_demo, fetch_connection] >> summarize
    retry_demo >> downstream_success_only >> downstream_if_any_success
    summarize >> downstream_if_any_success
    [downstream_if_any_success, summarize] >> final_audit >> finish
