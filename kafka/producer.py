import json
import os
import time
import argparse
import random

import csv
import logging
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

TOPIC = os.getenv("KAFKA_TOPIC", "bird-observations")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CSV_PATH = os.getenv("GBIF_FILE", "data/raw/bird_migration.csv")

BIRD_TEMPLATES = [
    {"sensor_id": "BIRD-001", "bird_name": "Ciconia ciconia (Cigogne blanche)", "lat": 48.8566, "lon": 2.3522},
    {"sensor_id": "BIRD-002", "bird_name": "Hirundo rustica (Hirondelle de cheminée)", "lat": 43.6047, "lon": 1.4442},
    {"sensor_id": "BIRD-003", "bird_name": "Falco tinnunculus (Faucon crécerelle)", "lat": 45.7640, "lon": 4.8357},
]


def safe_int(value, default=1):
    try:
        if value is None or value == "":
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


def safe_float(value, default=0.0):
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def create_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def replay_csv(producer, delay=0.5, max_rows=None):
    if not os.path.exists(CSV_PATH):
        logging.error(f"Fichier CSV introuvable : {CSV_PATH}")
        return

    sent = 0
    with open(CSV_PATH, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f, delimiter='\t')
        for row in reader:
            if max_rows and sent >= max_rows:
                logging.info(f"Limite atteinte ({max_rows} lignes)")
                break
            payload = {
                "gbifid": safe_int(row.get("gbifID") or row.get("gbifid"), 0),
                "scientificname": row.get("species", "").strip(),
                "eventdate": row.get("eventDate", "").strip(),
                "decimallatitude": safe_float(row.get("decimalLatitude", 0), 0.0),
                "decimallongitude": safe_float(row.get("decimalLongitude", 0), 0.0),
                "individualcount": safe_int(row.get("individualCount", 1), 1),
                "source": "csv_replay",
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }
            producer.send(TOPIC, payload)
            sent += 1
            logging.info(f"CSV  [{sent}] → {payload['gbifid']} | {payload['scientificname'][:30]}")
            time.sleep(delay)


def stream_birds(producer, delay=3):
    birds = [dict(b) for b in BIRD_TEMPLATES]
    seq = 0
    while True:
        for bird in birds:
            seq += 1
            bird["lat"] += random.uniform(-0.03, 0.03)
            bird["lon"] += random.uniform(-0.03, 0.03)
            now = datetime.now(timezone.utc)
            payload = {
                "gbifid": int(time.time() * 1000) + seq,
                "scientificname": bird["bird_name"],
                "eventdate": now.strftime("%Y-%m-%dT%H:%M:%S"),
                "decimallatitude": round(bird["lat"], 5),
                "decimallongitude": round(bird["lon"], 5),
                "individualcount": random.randint(1, 5),
                "source": "live_sensor",
                "ingested_at": now.isoformat(),
            }
            producer.send(TOPIC, payload)
            print(f"LIVE → {payload['gbifid']} | {payload['scientificname'][:40]:40s} | ({payload['decimallatitude']:.3f}, {payload['decimallongitude']:.3f})")
        time.sleep(delay)


def main():
    parser = argparse.ArgumentParser(description="Kafka producer for bird observations")
    parser.add_argument("--mode", choices=["csv", "streaming", "both"], default="csv")
    parser.add_argument("--csv-delay", type=float, default=0.5, help="Seconds between CSV rows")
    parser.add_argument("--live-delay", type=float, default=3, help="Seconds between live batches")
    parser.add_argument("--max-rows", type=int, default=None, help="Limite de lignes CSV à envoyer")
    args = parser.parse_args()

    producer = create_producer()
    print(f"Kafka producer → {BOOTSTRAP_SERVERS} topic={TOPIC}")

    try:
        if args.mode in ("csv", "both"):
            print(f"\nReplaying CSV: {CSV_PATH}")
            replay_csv(producer, args.csv_delay)
        if args.mode in ("streaming", "both"):
            print(f"\nStreaming bird telemetry (Ctrl+C to stop)")
            stream_birds(producer, args.live_delay)
    except KeyboardInterrupt:
        print("\nStopped by user")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
