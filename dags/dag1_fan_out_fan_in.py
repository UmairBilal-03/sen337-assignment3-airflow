from datetime import datetime
from pathlib import Path
import csv
import json
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "retail_data"


def prepare_orders(**context) -> str:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = DATA_DIR / "orders.csv"
    rows = [
        {"order_id": "1", "category": "Books", "amount": "25.00", "status": "completed"},
        {"order_id": "2", "category": "Tech", "amount": "150.00", "status": "completed"},
        {"order_id": "3", "category": "Tech", "amount": "90.00", "status": "refunded"},
        {"order_id": "4", "category": "Home", "amount": "60.00", "status": "completed"},
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["order_id", "category", "amount", "status"])
        writer.writeheader()
        writer.writerows(rows)
    return str(csv_path)


def sum_completed_sales(**context) -> float:
    csv_path = Path(context["ti"].xcom_pull(task_ids="prepare_orders"))
    total = 0.0
    with csv_path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["status"] == "completed":
                total += float(row["amount"])
    return round(total, 2)


def count_by_category(**context) -> dict[str, int]:
    csv_path = Path(context["ti"].xcom_pull(task_ids="prepare_orders"))
    counts: dict[str, int] = {}
    with csv_path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            cat = row["category"]
            counts[cat] = counts.get(cat, 0) + 1
    return counts


def count_refunds(**context) -> int:
    csv_path = Path(context["ti"].xcom_pull(task_ids="prepare_orders"))
    refunds = 0
    with csv_path.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["status"] == "refunded":
                refunds += 1
    return refunds


def write_summary(**context) -> None:
    ti = context["ti"]
    report = {
        "completed_sales": ti.xcom_pull(task_ids="sum_completed_sales"),
        "category_counts": ti.xcom_pull(task_ids="count_by_category"),
        "refund_count": ti.xcom_pull(task_ids="count_refunds"),
    }
    out_file = DATA_DIR / "dag1_summary.json"
    out_file.write_text(json.dumps(report, indent=2), encoding="utf-8")


with DAG(
    dag_id="retail_dag1_fan_out_fan_in",
    description="Fan-out parallel retail calculations and fan-in summary using all_done",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    t1 = PythonOperator(task_id="prepare_orders", python_callable=prepare_orders)
    t2 = PythonOperator(task_id="sum_completed_sales", python_callable=sum_completed_sales)
    t3 = PythonOperator(task_id="count_by_category", python_callable=count_by_category)
    t4 = PythonOperator(task_id="count_refunds", python_callable=count_refunds)
    t5 = PythonOperator(
        task_id="write_summary",
        python_callable=write_summary,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    t1 >> [t2, t3, t4] >> t5
