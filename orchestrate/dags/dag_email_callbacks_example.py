"""Airflow 3.2.2 style DAG demonstrating custom mail on success and failure."""

from datetime import timedelta

import pendulum
from airflow.models import Variable
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.utils.email import send_email

SUCCESS_TO = "data-success@example.com"
FAILURE_TO = "ops-alerts@example.com"


def _send_custom_email(to_address: str, status: str, context: dict) -> None:
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    run_id = context.get("run_id", "unknown")
    logical_date = context.get("logical_date")

    subject = f"[Airflow] {status} | {dag_id}.{task_id}"
    html_content = f"""
    <h3>Airflow Task {status}</h3>
    <p><b>DAG:</b> {dag_id}</p>
    <p><b>Task:</b> {task_id}</p>
    <p><b>Run ID:</b> {run_id}</p>
    <p><b>Logical Date:</b> {logical_date}</p>
    """

    send_email(to=to_address, subject=subject, html_content=html_content)


def on_task_success(context: dict) -> None:
    _send_custom_email(to_address=SUCCESS_TO, status="SUCCESS", context=context)


def on_task_failure(context: dict) -> None:
    _send_custom_email(to_address=FAILURE_TO, status="FAILURE", context=context)


def maybe_fail_for_demo(should_fail: bool = False) -> None:
    if should_fail:
        raise ValueError("Demo failure to trigger failure callback email")
    print("Task completed successfully.")


def maybe_fail_based_on_variable() -> None:
    force_failure = Variable.get("demo_force_failure_email", default_var="false")
    should_fail = str(force_failure).strip().lower() in {"1", "true", "yes", "y"}
    maybe_fail_for_demo(should_fail=should_fail)


with DAG(
    dag_id="dag_email_callbacks_example",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["airflow-3", "email", "callbacks"],
) as dag:
    start = EmptyOperator(task_id="start")

    prep = BashOperator(
        task_id="prep",
        bash_command='echo "Preparing email callback demo for {{ ds }}"',
    )

    success_task = PythonOperator(
        task_id="success_task",
        python_callable=maybe_fail_for_demo,
        op_kwargs={"should_fail": False},
        on_success_callback=on_task_success,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    failure_task = PythonOperator(
        task_id="failure_task",
        python_callable=maybe_fail_based_on_variable,
        on_failure_callback=on_task_failure,
        retries=2,
        retry_delay=timedelta(minutes=1),
    )

    finish = EmptyOperator(task_id="finish")

    start >> prep >> [success_task, failure_task] >> finish
