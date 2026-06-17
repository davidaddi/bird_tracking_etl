# Birds Tracking — Pipeline ETL & Streaming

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

```
GBIF CSV (6 GB)
      │
      ▼  PySpark — fenêtres 30 jours
┌─────────────────────┐
│  staging_occurrences│  données brutes VARCHAR
└──────────┬──────────┘
           │  cast · dédup · filtres
           ▼
┌─────────────────────┐
│  occurrences        │  données nettoyées, typées
└──────────┬──────────┘
           │  GROUP BY species / year / month / region
           ▼
┌─────────────────────┐
│  rpt_migration_     │  centroïdes lat/lon
│  monthly            │  Europe (lat > 36°) / Afrique
└─────────────────────┘
           │
           ▼
  Streamlit :8501

Streaming (Kafka) : CSV replay → Kafka topic → Consumer SQL → même DuckDB
```

---

## Démarrage rapide

```bash
# 1. Installer les dépendances
uv sync

# 2. Démarrer l'infra (Kafka, Airflow, PostgreSQL)
docker compose up -d

# 3. Pipeline batch  (PySpark → DuckDB)
uv run python run_pipeline.py --mode batch

# 4. Streaming       (Kafka CSV replay → DuckDB, 1 msg/10 s)
uv run python run_pipeline.py --mode streaming

# 5. Dashboard       (http://localhost:8501)
uv run python run_pipeline.py --mode dashboard

# Tout en une fois
uv run python run_pipeline.py --mode full
```

### Options utiles

| Option | Défaut | Description |
|---|---|---|
| `--mode` | `batch` | `batch` · `streaming` · `dashboard` · `full` |
| `--csv-delay` | `10.0` | Secondes entre chaque message Kafka |
| `--no-report` | — | Ne pas afficher le résumé DuckDB |

---

## Dashboard

| Visualisation | Détail |
|---|---|
| KPI cards | Observations · espèces · staging · rapport (auto-refresh 10 s) |
| Bar chart | Top 15 espèces par nombre d'observations |
| Line chart | Évolution mensuelle |
| Heatmap | Espèce × Mois (top 15) |
| Histogram | Distribution des effectifs |
| Carte mapbox | Observations géolocalisées (échantillon 1 000) |
| Flow map | Flux de migration mensuel — top 5 espèces |
| Data table | Rapport mensuel complet |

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
| Dashboard | http://localhost:8501 | — |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka UI | http://localhost:9090 | — |
