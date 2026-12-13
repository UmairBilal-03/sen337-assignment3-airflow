from datetime import datetime, timedelta
from pathlib import Path
import csv
import json
from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "retail_data"


def ingest_orders(**context) -> str:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / "batch_orders.csv"
    rows = [
        {"order_id": "10", "amount": "50.00", "valid": "1"},
        {"order_id": "11", "amount": "120.00", "valid": "1"},
        {"order_id": "12", "amount": "75.00", "valid": "1"},
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["order_id", "amount", "valid"])
        writer.writeheader()
        writer.writerows(rows)
    context["ti"].xcom_push(key="batch_file", value=str(path))
    return str(path)


def validate_orders(**context) -> None:
    path = Path(context["ti"].xcom_pull(task_ids="ingest_orders", key="batch_file"))
    with path.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    valid_rows = sum(1 for r in rows if r["valid"] == "1" and float(r["amount"]) > 0)
    context["ti"].xcom_push(key="valid_rows", value=valid_rows)
    context["ti"].xcom_push(key="total_rows", value=len(rows))


def score_orders(**context) -> None:
    path = Path(context["ti"].xcom_pull(task_ids="ingest_orders", key="batch_file"))
    total_amount = 0.0
    count = 0
    with path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            total_amount += float(row["amount"])
            count += 1
    avg_order_value = round(total_amount / max(count, 1), 2)
    context["ti"].xcom_push(key="avg_order_value", value=avg_order_value)


def evaluate_orders(**context) -> None:
    ti = context["ti"]
    valid_rows = ti.xcom_pull(task_ids="validate_orders", key="valid_rows") or 0
    total_rows = ti.xcom_pull(task_ids="validate_orders", key="total_rows") or 1
    avg_val = ti.xcom_pull(task_ids="score_orders", key="avg_order_value") or 0.0
    passed = (valid_rows / total_rows) >= 0.8 and avg_val >= 40.0
    ti.xcom_push(key="passed_gate", value=passed)


def decide_branch(**context) -> str:
    passed = context["ti"].xcom_pull(task_ids="evaluate_orders", key="passed_gate")
    return "promote_batch" if passed else "reject_batch"


def promote_batch(**context) -> None:
    avg_val = context["ti"].xcom_pull(task_ids="score_orders", key="avg_order_value")
    out = DATA_DIR / "promoted.json"
    out.write_text(json.dumps({"decision": "promote", "avg_order_value": avg_val}, indent=2), encoding="utf-8")


def reject_batch(**context) -> None:
    avg_val = context["ti"].xcom_pull(task_ids="score_orders", key="avg_order_value")
    out = DATA_DIR / "rejected.json"
    out.write_text(json.dumps({"decision": "reject", "avg_order_value": avg_val}, indent=2), encoding="utf-8")


with DAG(
    dag_id="retail_dag2_branching_pipeline",
    description="Branching pipeline using XCom and task retries",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    ingest = PythonOperator(
        task_id="ingest_orders",
        python_callable=ingest_orders,
        retries=2,
        retry_delay=timedelta(seconds=5),
    )
    validate = PythonOperator(task_id="validate_orders", python_callable=validate_orders)
    score = PythonOperator(task_id="score_orders", python_callable=score_orders)
    evaluate = PythonOperator(task_id="evaluate_orders", python_callable=evaluate_orders)
    branch = BranchPythonOperator(task_id="branch_decision", python_callable=decide_branch)
    promote = PythonOperator(task_id="promote_batch", python_callable=promote_batch)
    reject = PythonOperator(task_id="reject_batch", python_callable=reject_batch)

    ingest >> validate >> [score, evaluate] >> branch >> [promote, reject]
