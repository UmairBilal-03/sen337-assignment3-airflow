from datetime import datetime
from pathlib import Path
import csv
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "retail_data"


def write_daily_csv(ds: str, **context) -> str:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    target = DATA_DIR / f"daily_report_{ds}.csv"
    rows = [
        {"date": ds, "store": "Karachi-1", "revenue": "950.00"},
        {"date": ds, "store": "Lahore-1", "revenue": "1120.00"},
    ]
    with target.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["date", "store", "revenue"])
        writer.writeheader()
        writer.writerows(rows)
    return str(target)


with DAG(
    dag_id="retail_dag3_scheduled_idempotent",
    description="Daily scheduled pipeline with BashOperator and date-based idempotent output",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    prep = BashOperator(
        task_id="create_output_dir",
        bash_command='mkdir -p "{{ params.data_dir }}" && echo "Date: {{ ds }}"',
        params={"data_dir": str(DATA_DIR)},
    )
    generate = PythonOperator(
        task_id="write_daily_report",
        python_callable=write_daily_csv,
    )
    check = BashOperator(
        task_id="check_output_file",
        bash_command='ls -l "{{ params.data_dir }}/daily_report_{{ ds }}.csv"',
        params={"data_dir": str(DATA_DIR)},
    )

    prep >> generate >> check
