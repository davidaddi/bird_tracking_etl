"""
  1. Vérifie les prérequis (uv, docker)
  2. Crée les répertoires de données
  3. Crée le fichier .env si absent
  4. Installe les dépendances Python (uv sync)
  5. Démarre l'infrastructure Docker (Kafka, Airflow, PostgreSQL)
  6. Initialise Airflow (db init + utilisateur admin)
  7. Génère des données synthétiques si le CSV GBIF est absent
"""

import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

BASE = Path(__file__).resolve().parent

GREEN  = "\033[92m"
YELLOW = "\033[93m"
RED    = "\033[91m"
BOLD   = "\033[1m"
RESET  = "\033[0m"


def ok(msg):   print(f"  {GREEN}✓{RESET}  {msg}")
def warn(msg): print(f"  {YELLOW}⚠{RESET}  {msg}")
def err(msg):  print(f"  {RED}✗{RESET}  {msg}")
def step(n, title): print(f"\n{BOLD}[{n}] {title}{RESET}")


# ── Helpers ────────────────────────────────────────────────────────────────────

def run(cmd, **kwargs):
    """Run a command, raise on error."""
    return subprocess.run(cmd, check=True, cwd=BASE, **kwargs)


def run_safe(cmd, **kwargs):
    """Run a command, return True on success."""
    try:
        subprocess.run(cmd, check=True, cwd=BASE,
                       capture_output=True, **kwargs)
        return True
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False


def wait_for(label, check_fn, timeout=120, interval=3):
    """Poll check_fn() until it returns True or timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if check_fn():
            ok(f"{label} is ready")
            return True
        print(f"    waiting for {label}...", flush=True)
        time.sleep(interval)
    err(f"{label} did not become ready within {timeout}s")
    return False


# ── Steps ──────────────────────────────────────────────────────────────────────

def check_prerequisites():
    step(1, "Checking prerequisites")
    ok_count = 0

    # uv
    if shutil.which("uv"):
        ok("uv found")
        ok_count += 1
    else:
        err("uv not found — install it: https://docs.astral.sh/uv/getting-started/installation/")

    # Docker
    if run_safe(["docker", "info"]):
        ok("Docker daemon running")
        ok_count += 1
    elif shutil.which("docker"):
        err("Docker found but daemon is not running — start Docker Desktop first")
    else:
        err("Docker not found — install Docker Desktop")

    # Java (PySpark)
    if shutil.which("java"):
        ok("Java found (required by PySpark)")
        ok_count += 1
    else:
        warn("Java not found — PySpark (batch mode) will fail. Install Java 11+.")
        ok_count += 1  # non-blocking, just a warning

    if ok_count < 2:
        err("Missing prerequisites — fix them and re-run setup.py")
        sys.exit(1)


def create_directories():
    step(2, "Creating data directories")
    for d in ["data/raw", "data/processed", "data/fake"]:
        (BASE / d).mkdir(parents=True, exist_ok=True)
        ok(d)


def create_env():
    step(3, "Configuring .env")
    env_file = BASE / ".env"
    if env_file.exists():
        ok(".env already exists — skipping")
        return
    env_file.write_text(
        "GBIF_FILE=data/raw/bird_migration.csv\n"
        "DUCKDB_PATH=data/processed/birds.duckdb\n"
        "BATCH_DAYS=30\n"
        "AIRFLOW_HOME=/opt/airflow\n"
        "\n"
        "KAFKA_BOOTSTRAP_SERVERS=localhost:9092\n"
        "KAFKA_TOPIC=bird-observations\n"
        "KAFKA_SINK_BATCH=10000\n"
        "KAFKA_SINK_INTERVAL=10\n"
    )
    ok(".env created with default values")


def install_python_deps():
    step(4, "Installing Python dependencies (uv sync)")
    run(["uv", "sync"])
    ok("Virtual environment ready")


def start_docker():
    step(5, "Starting Docker services")
    run(["docker", "compose", "up", "-d", "--build"])
    ok("docker compose up -d")

    # Wait for PostgreSQL (Airflow backend)
    def postgres_ready():
        return run_safe([
            "docker", "compose", "exec", "-T", "postgres",
            "pg_isready", "-U", "airflow",
        ])
    wait_for("PostgreSQL", postgres_ready, timeout=60)

    # Wait for Kafka
    def kafka_ready():
        import socket
        try:
            with socket.create_connection(("localhost", 29092), timeout=2):
                return True
        except OSError:
            return False
    wait_for("Kafka", kafka_ready, timeout=90)


def init_airflow():
    step(6, "Initialising Airflow")

    # Wait for airflow-webserver container to be running
    def webserver_container_up():
        result = subprocess.run(
            ["docker", "compose", "ps", "--status", "running", "airflow-webserver"],
            cwd=BASE, capture_output=True, text=True,
        )
        return "airflow-webserver" in result.stdout
    wait_for("Airflow webserver container", webserver_container_up, timeout=120)

    # db init
    print("    Running airflow db init...")
    if run_safe([
        "docker", "compose", "exec", "-T", "airflow-webserver",
        "airflow", "db", "init",
    ]):
        ok("Airflow DB initialised")
    else:
        warn("Airflow db init failed (may already be initialised)")

    # create admin user (idempotent — ignore error if user already exists)
    print("    Creating admin user...")
    run_safe([
        "docker", "compose", "exec", "-T", "airflow-webserver",
        "airflow", "users", "create",
        "--username", "admin",
        "--password", "admin",
        "--firstname", "Admin",
        "--lastname", "User",
        "--role", "Admin",
        "--email", "admin@example.com",
    ])
    ok("Airflow admin user ready (admin / admin)")

    # Wait for HTTP endpoint
    def airflow_http_ready():
        try:
            urllib.request.urlopen("http://localhost:8080/health", timeout=3)
            return True
        except Exception:
            return False
    wait_for("Airflow HTTP", airflow_http_ready, timeout=120)


def check_data():
    step(7, "Checking GBIF dataset")
    csv_path = BASE / "data" / "raw" / "bird_migration.csv"
    if csv_path.exists():
        size_mb = csv_path.stat().st_size / 1_048_576
        ok(f"GBIF CSV found ({size_mb:.0f} MB)")
        return

    warn("GBIF CSV not found at data/raw/bird_migration.csv")
    print("    Generating 50 000 synthetic rows for demo...")
    script = BASE / "scripts" / "generate_sample.py"
    if script.exists():
        if run_safe(["uv", "run", "python", str(script)]):
            ok("Synthetic data generated (50 000 rows)")
        else:
            warn("Could not generate sample data — run scripts/generate_sample.py manually")
    else:
        warn("Place your GBIF CSV at data/raw/bird_migration.csv before running the pipeline")


def print_summary():
    print(f"""
{BOLD}{'=' * 55}
  Setup complete — Birds Tracking is ready
{'=' * 55}{RESET}

{BOLD}Run the pipeline:{RESET}

  Batch (PySpark → DuckDB)
    uv run python run_pipeline.py --mode batch

  Streaming (Kafka CSV replay → DuckDB, 1 msg/10 s)
    uv run python run_pipeline.py --mode streaming

  Dashboard (http://localhost:8501)
    uv run python run_pipeline.py --mode dashboard

  Everything at once
    uv run python run_pipeline.py --mode full

{BOLD}Interfaces:{RESET}
  Dashboard  → http://localhost:8501
  Airflow    → http://localhost:8080   (admin / admin)
  Kafka UI   → http://localhost:9090
""")


# ── Entry point ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print(f"\n{BOLD}Birds Tracking — Setup{RESET}")
    print("=" * 55)

    check_prerequisites()
    create_directories()
    create_env()
    install_python_deps()
    start_docker()
    init_airflow()
    check_data()
    print_summary()
