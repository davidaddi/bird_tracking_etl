# Creates data directories (raw, processed, fake)
# Creates .env from .env.example if missing
# Installs Python dependencies
# Generates sample data if missing
# Pulls Docker images

import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

BASE = Path(__file__).resolve().parent

DIRECTORIES = [
    "data/raw",
    "data/processed",
    "data/fake",
    "dags",
    "etl",
    "kafka",
    "scripts",
]

DEPENDENCIES = [
    "duckdb>=1.0.0",
    "pandas>=2.2.0",
    "python-dotenv>=1.0.0",
    "pyarrow>=17.0.0",
    "kafka-python>=2.0.2",
    "streamlit>=1.35.0",
    "plotly>=5.20.0",
    "psycopg2-binary>=2.9.0",
]

DOCKER_IMAGES = [
    "postgres:16",
    "apache/airflow:2.9.3",
    "confluentinc/cp-zookeeper:7.7.0",
    "confluentinc/cp-kafka:7.7.0",
    "provectuslabs/kafka-ui:latest",
]


def create_directories() -> None:
    log.info("Step 1: creating directories...")
    for d in DIRECTORIES:
        path = BASE / d
        path.mkdir(parents=True, exist_ok=True)
        log.info("  ✓ %s", d)


def copy_env() -> None:
    log.info("Step 2: .env file...")
    env_file = BASE / ".env"
    env_example = BASE / ".env.example"
    if env_file.exists():
        log.info("  .env already exists — skipping")
        return
    if env_example.exists():
        shutil.copy(env_example, env_file)
        log.info("  ✓ Created .env from .env.example")
    else:
        log.info("  No .env.example found — writing default .env")
        env_file.write_text("""GBIF_FILE=data/raw/bird_migration.csv
DUCKDB_PATH=data/processed/birds.duckdb
BATCH_DAYS=30
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=bird-observations
KAFKA_SINK_BATCH=10000
KAFKA_SINK_INTERVAL=10
""")


def install_deps() -> None:
    log.info("Step 3: installing Python dependencies...")
    try:
        import duckdb  # noqa
        log.info("  duckdb already available")
    except ImportError:
        log.info("  Installing via pip...")
        subprocess.run(
            [sys.executable, "-m", "pip", "install"] + DEPENDENCIES,
            check=True,
        )
        log.info("  ✓ Dependencies installed")


def generate_sample_data() -> None:
    log.info("Step 4: checking sample data...")
    csv_path = BASE / "data" / "raw" / "bird_migration.csv"
    if csv_path.exists():
        log.info("  Sample CSV already exists (%d rows)", len(csv_path.read_text().splitlines()) - 1)
        return

    log.info("  Generating 10000 sample rows...")
    script = BASE / "scripts" / "generate_sample.py"
    if script.exists():
        subprocess.run([sys.executable, str(script)], check=True)
        log.info("  ✓ Sample data generated")
    else:
        log.warning("  generate_sample.py not found — create sample data manually")


def check_docker() -> None:
    log.info("Step 5: checking Docker...")
    try:
        subprocess.run(
            ["docker", "compose", "version"],
            check=True, capture_output=True,
        )
        log.info("  ✓ Docker Compose available")

        # Pull images in background
        log.info("  Pulling images (may take a few minutes)...")
        subprocess.run(
            ["docker", "compose", "pull"],
            cwd=BASE, check=True,
        )
        log.info("  ✓ Docker images pulled")
    except (subprocess.CalledProcessError, FileNotFoundError):
        log.warning("  Docker not available — start Docker Desktop before running the pipeline")


def main() -> None:
    log.info("=" * 50)
    log.info("  Birds Tracking — Pipeline Setup")
    log.info("=" * 50)

    create_directories()
    copy_env()
    install_deps()
    generate_sample_data()
    check_docker()

    log.info("=" * 50)
    log.info("  Setup complete!")
    log.info("=" * 50)
    log.info("")
    log.info("  Next steps:")
    log.info("")
    log.info("  1. Start infrastructure:")
    log.info("       docker compose up -d")
    log.info("")
    log.info("  2. Init Airflow (first time):")
    log.info("       docker compose exec airflow-webserver airflow db init")
    log.info("       docker compose exec airflow-webserver airflow users create \\")
    log.info("           --username admin --password admin --firstname Admin \\")
    log.info("           --lastname User --role Admin --email admin@example.com")
    log.info("")
    log.info("  3. Run batch pipeline:")
    log.info("       uv run python run_pipeline.py --mode csv")
    log.info("")
    log.info("  4. Open dashboard:")
    log.info("       uv run streamlit run dashboard/dashboard.py")
    log.info("       http://localhost:8501")
    log.info("")
    log.info("  5. Airflow: http://localhost:8080 (admin/admin)")
    log.info("  6. Kafka UI: http://localhost:9090")


if __name__ == "__main__":
    main()
