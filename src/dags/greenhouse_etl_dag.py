from datetime import datetime, timedelta
import os
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

# Pastikan folder src/etl bisa di-import dari dalam lingkungan Airflow
ETL_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "etl"))
if ETL_DIR not in sys.path:
    sys.path.insert(0, ETL_DIR)

from clean_and_transform import run_mongo_etl_pipeline  # noqa: E402

default_args = {
    "owner": "aryu-orang2-etl-dq",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def execute_batch_etl(**context):
    """Menjalankan pipeline ETL Pandas + DQ audit dari MongoDB ke MySQL & PostgreSQL DW."""
    batch_limit = int(os.getenv("ETL_BATCH_LIMIT", "50000"))
    run_mongo_etl_pipeline(batch_limit=batch_limit)


with DAG(
    dag_id="greenhouse_hydroponic_etl_dq",
    default_args=default_args,
    description="Batch ETL Pandas, 4-rule Data Quality audit, and Star Schema load for Greenhouse Topik 3 Varian A",
    schedule="0 * * * *",  # Jalan setiap jam pada menit ke-0
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=["greenhouse", "etl", "data-quality", "pid-c-07"],
) as dag:
    run_etl_and_dq_task = PythonOperator(
        task_id="clean_transform_and_load_dw",
        python_callable=execute_batch_etl,
    )