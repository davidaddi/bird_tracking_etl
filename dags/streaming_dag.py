from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "birds_tracking",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

CONSUMER_SCRIPT = "uv run python kafka/consumer.py --group-id airflow-consumer --batch 10000"


def _check_topic(**context):
    from kafka import KafkaConsumer, KafkaProducer
    import os

    topic = os.getenv("KAFKA_TOPIC", "bird-observations")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id="airflow-check",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: v,
    )
    end_offsets = consumer.end_offsets(consumer.assignment()) if consumer.assignment() else {}
    total = sum(end_offsets.values()) if end_offsets else 0
    consumer.close()
    context["ti"].xcom_push(key="pending_messages", value=total)
    return total


with DAG(
    dag_id="streaming_consumer",
    description="Kafka consumer DAG — ingère le flux temps reel dans DuckDB",
    default_args=default_args,
    schedule="*/5 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["gbif", "birds", "streaming", "kafka"],
) as dag:

    check_topic = PythonOperator(
        task_id="check_kafka_topic",
        python_callable=_check_topic,
    )

    run_consumer = BashOperator(
        task_id="run_consumer_batch",
        bash_command=f"{CONSUMER_SCRIPT} --interval 30",
    )

    check_topic >> run_consumer
