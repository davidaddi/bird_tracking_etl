"""
Génère un fichier Parquet de test simulant des données GBIF.
Usage : uv run python scripts/generate_sample.py
"""

import random
from datetime import datetime, timedelta

import duckdb
import pandas as pd

from config import RAW_DIR

SPECIES = [
    "Hirundo rustica",
    "Turdus merula",
    "Parus major",
    "Fringilla coelebs",
    "Columba palumbus",
    "Erithacus rubecula",
    "Sturnus vulgaris",
    "Corvus corone",
    "Pica pica",
    "Anas platyrhynchos",
]

COUNTRIES = ["FR", "DE", "ES", "IT", "GB", "NL", "BE", "CH", "PT", "PL"]


def generate(num_rows=100_000):
    random.seed(42)
    base_date = datetime(2010, 1, 1)

    rows = []
    for i in range(num_rows):
        gbif_id = 100_000_000 + i
        date = base_date + timedelta(days=random.randint(0, 5475))
        lat = round(random.uniform(35.0, 55.0), 4)
        lon = round(random.uniform(-10.0, 10.0), 4)
        species = random.choice(SPECIES)
        country = random.choice(COUNTRIES)

        rows.append(
            {
                "gbifID": gbif_id,
                "occurrenceID": f"URN:catalog:{gbif_id}",
                "basisOfRecord": "HUMAN_OBSERVATION",
                "scientificName": species,
                "species": species,
                "genus": species.split()[0],
                "family": "",
                "decimalLatitude": lat,
                "decimalLongitude": lon,
                "eventDate": date.strftime("%Y-%m-%d"),
                "year": date.year,
                "month": date.month,
                "day": date.day,
                "countryCode": country,
                "locality": "",
                "coordinateUncertaintyInMeters": random.randint(10, 5000),
                "kingdom": "Animalia",
                "phylum": "Chordata",
                "class": "Aves",
            }
        )

    df = pd.DataFrame(rows)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    path = RAW_DIR / "gbif_occurrences.parquet"
    duckdb.sql("SELECT * FROM df").write_parquet(str(path))
    print(f"Généré : {path} ({num_rows} occurrences)")


if __name__ == "__main__":
    generate()
