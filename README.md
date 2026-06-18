# Birds Tracking Pipeline

Pipeline batch + streaming pour le suivi de la migration des oiseaux à partir du dataset GBIF (12 M lignes, ~6 GB).

**Projet Final ETL & Pipeline Orchestration | ESILV MSc A4**

---

## Stack

| Composant | Technologie |
|---|---|
| Traitement batch | PySpark `local[*]` |
| Stockage | DuckDB (colonnaire, sans serveur) |
| Streaming | Apache Kafka + Zookeeper |
| Orchestration | Apache Airflow 2.9 |
| Dashboard | Streamlit + Plotly |
| Infrastructure | Docker Compose |
| Runtime Python | uv + Python 3.12 |

---

## Architecture
<img src='Projet_ETL.jpg'/>

---

## Démarrage

```bash
# 1. Installer les dépendances
uv sync

# 2. Démarrer l'infra
docker compose up -d

# 3. Pipeline batch
uv run python run_pipeline.py --mode batch

# 4. Streaming (Kafka CSV → DuckDB, 1 msg/10 s)
uv run python run_pipeline.py --mode streaming

# 5. Dashboard
uv run python run_pipeline.py --mode dashboard
```

### Options utiles

| Option | Défaut | Description |
|---|---|---|
| `--mode` | `batch` | `batch` · `streaming` · `dashboard` · `full` |
| `--csv-delay` | `10.0` | Secondes entre chaque message Kafka |

---


## Structure

```
birds_tracking/
├── run_pipeline.py          # Point d'entrée unique
├── config.py                # Chemins, paramètres (lit .env)
├── .env                     # Variables d'environnement
├── etl/
│   ├── extract.py           # Lecture CSV via PySpark
│   ├── transform.py         # clean_staging · transform_occurrences
│   ├── load.py              # Parquet intermédiaire → DuckDB
│   ├── pipeline.py          # run() · run_next_batch() + watermark
│   └── schema.py            # DDL + SQL agrégation
├── kafka/
│   ├── producer.py          # Replay CSV → topic Kafka
│   └── consumer.py          # Micro-batch SQL → DuckDB
├── dags/
│   ├── gbif_etl_dag.py      # DAG batch @daily
│   └── streaming_dag.py     # DAG streaming */5 * * * *
├── dashboard/
│   ├── dashboard.py         # App Streamlit
│   └── plots/               # Modules Plotly
├── docker-compose.yml
└── architecture.drawio
```

---

## Interfaces

| Service | URL | Accès |
|---|---|---|
| Dashboard | http://localhost:8501 |  |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka UI | http://localhost:9090 | |
