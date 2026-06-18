# Setup


## Installation en une commande

```bash
cd birds_tracking
python setup.py
```

Le script fait tout dans l'ordre :

1. Vérifie les prérequis (uv, docker, java)
2. Crée les répertoires `data/raw`, `data/processed`, `data/fake`
3. Génère `.env` avec les valeurs par défaut
4. Lance `uv sync` — installe les dépendances Python
5. Lance `docker compose up -d --build` — démarre Kafka, Airflow, PostgreSQL
6. Initialise Airflow (db init + utilisateur admin/admin)
7. Génère 50 000 lignes synthétiques si le CSV GBIF est absent

---

## Lancer le pipeline

```bash
# Batch (traitement PySpark par fenetre de 30 jours)
uv run python run_pipeline.py --mode batch

# Streaming
uv run python run_pipeline.py --mode streaming

# Dashboard (streaming + dashboard lancé)
uv run python run_pipeline.py --mode dashboard
```

---

## Vérifier l'état des tables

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

---

## Réinitialiser la base

```bash
rm -f data/processed/birds.duckdb
uv run python run_pipeline.py --mode batch
```

Le watermark batch est stocké dans DuckDB — supprimer le fichier repart de zéro.

---

## Interfaces

| Service | URL | Accès |
|---|---|---|
| Dashboard | http://localhost:8501 | — |
| Airflow | http://localhost:8080 | admin ; admin |
| Kafka UI | http://localhost:9090 | — |
