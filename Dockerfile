FROM apache/airflow:2.9.3-python3.12

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config.py ${AIRFLOW_HOME}/config.py
COPY .env ${AIRFLOW_HOME}/.env
COPY etl/ ${AIRFLOW_HOME}/etl/
COPY dags/ ${AIRFLOW_HOME}/dags/
COPY scripts/ ${AIRFLOW_HOME}/scripts/
# data/ est monté via docker-compose volumes, pas besoin de le copier

ENV PYTHONPATH=${AIRFLOW_HOME}
