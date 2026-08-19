# Airflow-sample-dags

Sample Apache Airflow DAGs using Airflow 3.2.2-style imports and patterns.

## Project Structure

```
orchestrate/
	dags/
		dag_bash_operator_example.py
		dag_python_operator_example.py
		dag_taskflow_api_example.py
		dag_branch_shortcircuit_example.py
		dag_external_python_script_example.py
			dag_email_callbacks_example.py
			dag_variables_connections_retry_trigger_example.py
	python_scripts/
		print_context.py
		generate_numbers.py
		summarize_numbers.py
```

## DAG Patterns Included

1. `dag_bash_operator_example`
- Uses `BashOperator` and `EmptyOperator`
- Demonstrates simple shell execution and Jinja templating (`{{ ds }}`)

2. `dag_python_operator_example`
- Uses `PythonOperator` and XCom passing between tasks
- Demonstrates `op_kwargs` and task dependency chaining

3. `dag_taskflow_api_example`
- Uses TaskFlow API decorators (`@dag`, `@task`)
- Demonstrates function-style DAG authoring

4. `dag_branch_shortcircuit_example`
- Uses `BranchPythonOperator` and `ShortCircuitOperator`
- Demonstrates conditional branching and optional execution

5. `dag_external_python_script_example`
- Uses `BashOperator` and `PythonOperator`
- Demonstrates running external Python scripts from `orchestrate/python_scripts`

6. `dag_email_callbacks_example`
- Demonstrates custom `on_success_callback` and `on_failure_callback`
- Sends success and failure notifications to different recipient addresses

7. `dag_variables_connections_retry_trigger_example`
- Demonstrates fetching Airflow Variables and Connections
- Includes retries, retry delays, and multiple trigger rules (`all_success`, `all_done`, `none_failed_min_one_success`)

## Airflow 3.2.2 Notes

- DAG definitions use `from airflow.sdk import DAG` or TaskFlow decorators from `airflow.sdk`.
- Operators use the standard provider import paths, such as:
	- `airflow.providers.standard.operators.bash`
	- `airflow.providers.standard.operators.python`
	- `airflow.providers.standard.operators.empty`