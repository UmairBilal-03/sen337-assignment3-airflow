# SEN 337 Assignment 3 - Apache Airflow DAGs

**Name:** Umair Latif 
**Enrollment Number:** 02-131232-002 

## DAG 1: `retail_dag1_fan_out_fan_in`
Reads sample retail order rows, computes completed revenue, category counts, and refund count in parallel tasks, and writes a combined summary using `TriggerRule.ALL_DONE`. This demonstrates fan-out and fan-in task flow, parallel execution, explicit `>>` dependencies, and a non-default trigger rule.

## DAG 2: `retail_dag2_branching_pipeline`
Ingests a batch of orders, validates row integrity, computes an average order score, evaluates quality rules, branches to either `promote_batch` or `reject_batch`, and configures task retries with `retry_delay`. This demonstrates `BranchPythonOperator`, XCom data sharing between tasks, and retry behavior.

## DAG 3: `retail_dag3_scheduled_idempotent`
Runs on a `@daily` schedule with `BashOperator` tasks and writes a report named `daily_report_{{ ds }}.csv` keyed by the logical date. `catchup` is set to `False` so Airflow does not automatically backfill past dates on a local laptop demo and instead runs only scheduled or manually triggered dates cleanly.

## Setup and Running
Installed Airflow version is listed in `requirements.txt` (verified via `airflow version`). Create a virtual environment, set `AIRFLOW_HOME` to the repository root, install from `requirements.txt`, and run `airflow standalone` to start the scheduler, DAG processor, and web UI on port `8080`.

## Screenshots
- `screenshots/dag1_graph.png` and `screenshots/dag1_run.png`
- `screenshots/dag2_graph.png` and `screenshots/dag2_run.png`
- `screenshots/dag3_graph.png` and `screenshots/dag3_run.png`
