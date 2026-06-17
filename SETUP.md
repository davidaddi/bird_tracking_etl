# Setup

## Prérequis

- Python 3.12+
- [uv](https://docs.astral.sh/uv/) — gestionnaire de packages
- Docker Desktop (pour Kafka, Airflow, PostgreSQL)
- Java 11+ (requis par PySpark)
- Dataset GBIF : `data/raw/bird_migration.csv`

---

## 1. Installation

```bash
uv sync
```

Crée l'environnement virtuel et installe toutes les dépendances.

---

## 2. Infrastructure Docker

```bash
docker compose up -d
docker compose ps
```

Services attendus : `postgres`, `airflow-webserver`, `airflow-scheduler`, `zookeeper`, `kafka`, `kafka-ui`.

---

## 3. Première exécution

### Batch (PySpark → DuckDB)

Traite le CSV par fenêtres de 30 jours. Le watermark reprend là où il s'est arrêté à chaque relance.

```bash
uv run python run_pipeline.py --mode batch
```

Résultat attendu :
```
occurrences=XXXXX, report=XXXXX
  staging_occurrences : ...
  occurrences         : ...
  rpt_migration_monthly: ...
```

### Streaming (Kafka CSV replay → DuckDB)

Démarre le consumer en arrière-plan puis rejoue le CSV dans Kafka (1 message toutes les 10 s).

```bash
uv run python run_pipeline.py --mode streaming --csv-delay 10
```


### Dashboard Streamlit

```bash
uv run python run_pipeline.py --mode dashboard
# → http://localhost:8501
```

---

## 5. Vérifications

```bash
uv run python -c "
import duckdb
from config import DUCKDB_PATH
con = duckdb.connect(DUCKDB_PATH)
for t in ['staging_occurrences', 'occurrences', 'rpt_migration_monthly']:
    n = con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]
    print(f'{t:30s}: {n:,}')
con.close()
"
```

Vérifier Kafka :

```bash
docker compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
# → bird-observations
```

---

## 6. Réinitialiser la base

```bash
rm -f data/processed/birds.duckdb
uv run python run_pipeline.py --mode batch
```

(supprimer le fichier duckdb repart de zéro)

---

## Interfaces

| Service | URL | Accès |
|---|---|---|
| Dashboard | http://localhost:8501 | — |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka UI | http://localhost:9090 | — |
