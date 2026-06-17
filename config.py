import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).parent
load_dotenv(BASE_DIR / ".env")

DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"

GBIF_FILE = os.getenv("GBIF_FILE", str(RAW_DIR / "bird_migration.csv"))
DUCKDB_PATH = os.getenv("DUCKDB_PATH", str(PROCESSED_DIR / "birds.duckdb"))

TABLE = "occurrences"
BATCH_DAYS = int(os.getenv("BATCH_DAYS", "30"))

REQUIRED_FIELDS = [
    "gbifid",
    "decimallatitude",
    "decimallongitude",
    "eventdate",
    "scientificname",
]
