from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from etl.pipeline import run_next_batch
from etl.extract import get_min_max_dates
from etl.load import get_processed_max_date, ensure_schemas
from config import BATCH_DAYS, DUCKDB_PATH
import duckdb
import logging

logger = logging.getLogger(__name__)

default_args = {
    "owner": "birds_tracking",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


def _compute_dates(**context):
    con = duckdb.connect(DUCKDB_PATH)
    ensure_schemas(con)
    last = get_processed_max_date(con)
    con.close()

    if last is None:
        src_min, _ = get_min_max_dates()
        date_from = (
            src_min
            if isinstance(src_min, datetime)
            else datetime.strptime(str(src_min)[:10], "%Y-%m-%d")
        )
    else:
        last_dt = (
            last
            if isinstance(last, datetime)
            else datetime.strptime(str(last)[:10], "%Y-%m-%d")
        )
        date_from = last_dt + timedelta(days=1)

    date_to = date_from + timedelta(days=BATCH_DAYS)
    date_from_str = str(date_from.date() if hasattr(date_from, "date") else date_from)
    date_to_str = str(date_to.date() if hasattr(date_to, "date") else date_to)

    context["ti"].xcom_push(key="date_from", value=date_from_str)
    context["ti"].xcom_push(key="date_to", value=date_to_str)
    logger.info("Batch planifié : %s -> %s", date_from_str, date_to_str)


def _run_pipeline(**context):
    ti = context["ti"]
    date_from = ti.xcom_pull(key="date_from")
    date_to = ti.xcom_pull(key="date_to")

    from etl.pipeline import run
    counts = run(date_from=date_from, date_to=date_to)
    logger.info(
        "Pipeline PySpark terminée: occurrences=%d report=%d",
        counts["occurrences"], counts["report"],
    )
    return counts


with DAG(
    dag_id="gbif_batch_etl",
    description="ETL batch GBIF oiseaux — extraction, transformations PySpark, chargement DuckDB",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["gbif", "birds", "etl", "batch", "pyspark"],
) as dag:

    compute_dates_task = PythonOperator(
        task_id="compute_dates",
        python_callable=_compute_dates,
    )

    run_pipeline_task = PythonOperator(
        task_id="run_pyspark_pipeline",
        python_callable=_run_pipeline,
    )

    compute_dates_task >> run_pipeline_task
