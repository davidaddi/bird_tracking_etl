"""
run_pipeline.py  |  Birds Tracking — Pipeline ELT & Streaming | ESILV MSc A4
--------------------------------------------------------------------------------
Usage:
    uv run python run_pipeline.py --mode batch      # PySpark ETL (CSV → DuckDB)
    uv run python run_pipeline.py --mode streaming  # Docker + Kafka + CSV replay → DuckDB
    uv run python run_pipeline.py --mode dashboard  # Docker + Streamlit (http://localhost:8501)
    uv run python run_pipeline.py --mode full       # batch + streaming + dashboard

Options:
    --csv-delay FLOAT   Délai entre chaque message CSV en streaming (défaut : 0.01s)
    --no-report         Ne pas afficher le résumé DuckDB à la fin
"""

import argparse
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

BASE = Path(__file__).resolve().parent


def step(msg: str) -> None:
    print(f"\n{'=' * 60}")
    print(f"  {msg}")
    print("=" * 60)


def run_docker_compose() -> None:
    """Start Docker Compose services in detached mode."""
    step("Starting Docker Compose services")
    subprocess.run(
        ["docker", "compose", "up", "-d"],
        cwd=BASE,
        check=True,
    )
    print("  Docker Compose services started")


def wait_for_kafka(timeout: int = 60) -> None:
    """Wait until Kafka is reachable on localhost:9092."""
    step("Waiting for Kafka to become available")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("localhost", 29092), timeout=2):
                print("  Kafka reachable on localhost:9092")
                return
        except OSError:
            print("  Kafka not ready yet, retrying...")
            time.sleep(2)
    raise RuntimeError("Kafka did not become available within timeout")


def run_batch_elt() -> None:
    """Run one batch window via run_next_batch (BATCH_DAYS from .env, default 30 days)."""
    step("Batch ELT — PySpark extraction + transformations + chargement DuckDB")
    subprocess.run(
        [sys.executable, "-c",
         "from etl.pipeline import run_next_batch; r = run_next_batch(); "
         "print(f'occurrences={r[\"occurrences\"]}, report={r[\"report\"]}')"],
        cwd=BASE,
        check=False,
    )


def run_consumer() -> subprocess.Popen:
    """Start Kafka consumer in background, return process handle."""
    step("Starting Kafka consumer (background)")
    consumer = subprocess.Popen(
        [sys.executable, "kafka/consumer.py", "--group-id", "pipeline-run", "--batch", "10000"],
        cwd=BASE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    print(f"  Consumer PID: {consumer.pid}")
    return consumer


def run_producer(delay: float = 0.01) -> None:
    """Replay the CSV dataset through Kafka."""
    step(f"Starting Kafka producer — CSV replay (delay={delay}s)")
    print("  Replaying CSV dataset...")
    subprocess.run(
        [sys.executable, "kafka/producer.py", "--mode", "csv", "--csv-delay", str(delay)],
        cwd=BASE,
        check=False,
    )


def run_dashboard(background: bool = False) -> Optional[subprocess.Popen]:
    """Start Streamlit dashboard."""
    step("Starting Streamlit dashboard")
    if background:
        proc = subprocess.Popen(
            [sys.executable, "-m", "streamlit", "run", "dashboard/dashboard.py", "--server.port", "8501"],
            cwd=BASE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        print(f"  Streamlit PID: {proc.pid}")
        print("  http://localhost:8501")
        return proc

    print("  http://localhost:8501")
    subprocess.run(
        [sys.executable, "-m", "streamlit", "run", "dashboard/dashboard.py", "--server.port", "8501"],
        cwd=BASE,
        check=False,
    )
    return None


def show_report() -> None:
    """Print summary from DuckDB."""
    step("Rapport pipeline")
    subprocess.run(
        [sys.executable, "-c", """
import duckdb
from config import DUCKDB_PATH
con = duckdb.connect(DUCKDB_PATH)
print()
for t in ['staging_occurrences', 'occurrences', 'rpt_migration_monthly']:
    c = con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]
    print(f'  {t:30s}: {c}')
print()
rows = con.execute('''
    SELECT species, year, month, region, observation_count, individual_count
    FROM rpt_migration_monthly
    ORDER BY observation_count DESC LIMIT 5
''').fetchall()
for r in rows:
    print(f'  {r[0][:45]:45s} {r[1]}-{r[2]:02d} {r[3]:8s} obs={r[4]:4d} indiv={r[5]:4d}')
con.close()
        """],
        cwd=BASE,
        check=False,
    )


def terminate_process(proc: Optional[subprocess.Popen], name: str) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        print(f"Stopping {name} (PID {proc.pid})...")
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Birds Tracking — Pipeline ELT & Streaming",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Modes:\n"
            "  batch      PySpark ETL : CSV → DuckDB (pas de Docker)\n"
            "  streaming  Docker + Kafka : CSV replay → DuckDB\n"
            "  dashboard  Docker + Streamlit sur http://localhost:8501\n"
            "  full       batch + streaming + dashboard\n"
        ),
    )
    parser.add_argument(
        "--mode", choices=["batch", "streaming", "dashboard", "full"],
        default="batch",
        help="Mode d'exécution (défaut : batch)",
    )
    parser.add_argument(
        "--csv-delay", type=float, default=10.0,
        help="Délai entre chaque message CSV en streaming (défaut : 10s)",
    )
    parser.add_argument(
        "--no-report", action="store_true",
        help="Ne pas afficher le résumé DuckDB à la fin",
    )
    args = parser.parse_args()

    print()
    print("Birds Tracking — Pipeline ELT & Streaming")
    print("=" * 60)

    consumer_proc: Optional[subprocess.Popen] = None
    dashboard_proc: Optional[subprocess.Popen] = None

    if args.mode in ("streaming", "dashboard", "full"):
        run_docker_compose()
        wait_for_kafka()

    if args.mode == "batch":
        run_batch_elt()
        if not args.no_report:
            show_report()

    elif args.mode == "streaming":
        consumer_proc = run_consumer()
        time.sleep(3)
        try:
            run_producer(args.csv_delay)
        except KeyboardInterrupt:
            print("\nInterruption utilisateur")
        finally:
            terminate_process(consumer_proc, "Kafka consumer")
        if not args.no_report:
            show_report()

    elif args.mode == "dashboard":
        run_dashboard(background=False)

    elif args.mode == "full":
        run_batch_elt()
        consumer_proc = run_consumer()
        dashboard_proc = run_dashboard(background=True)
        time.sleep(3)
        try:
            run_producer(args.csv_delay)
        except KeyboardInterrupt:
            print("\nInterruption utilisateur")
        finally:
            terminate_process(consumer_proc, "Kafka consumer")
            terminate_process(dashboard_proc, "Streamlit dashboard")
        if not args.no_report:
            show_report()

    print("\n✓ Terminé")


if __name__ == "__main__":
    main()
