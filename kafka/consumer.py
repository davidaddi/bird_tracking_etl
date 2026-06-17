import json
import os
import sys
import time
import argparse
from pathlib import Path
from datetime import datetime

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dotenv import load_dotenv
from kafka import KafkaConsumer

from config import DUCKDB_PATH
from etl.schema import STAGING_DDL, OCCURRENCES_DDL, RPT_MIGRATION_MONTHLY_DDL

# Transforms SQL inline — le consumer traite des micro-batches, pas besoin de Spark
_CLEAN_STAGING_SQL = """
DELETE FROM staging_occurrences
WHERE rowid NOT IN (
    SELECT MIN(rowid) FROM staging_occurrences
    WHERE gbifid IS NOT NULL AND TRIM(gbifid) != ''
    GROUP BY gbifid
);
"""

_TRANSFORM_OCCURRENCES_SQL = """
INSERT OR REPLACE INTO occurrences (
    gbifid, scientificname, decimallatitude, decimallongitude,
    eventdate, year, month, day, individualcount
)
SELECT
    CAST(COALESCE(s.gbifid, '0') AS BIGINT),
    NULLIF(TRIM(s.scientificname), ''),
    CAST(NULLIF(TRIM(s.decimallatitude), '') AS DOUBLE),
    CAST(NULLIF(TRIM(s.decimallongitude), '') AS DOUBLE),
    CAST(NULLIF(TRIM(s.eventdate), '') AS DATE),
    CAST(EXTRACT(YEAR  FROM CAST(NULLIF(TRIM(s.eventdate), '') AS DATE)) AS SMALLINT),
    CAST(EXTRACT(MONTH FROM CAST(NULLIF(TRIM(s.eventdate), '') AS DATE)) AS SMALLINT),
    CAST(EXTRACT(DAY   FROM CAST(NULLIF(TRIM(s.eventdate), '') AS DATE)) AS SMALLINT),
    CAST(NULLIF(TRIM(s.individualcount), '') AS BIGINT)
FROM staging_occurrences s
WHERE NULLIF(TRIM(s.scientificname), '') IS NOT NULL;
"""

_TRANSFORM_MIGRATION_MONTHLY_SQL = """
DELETE FROM rpt_migration_monthly;
INSERT OR REPLACE INTO rpt_migration_monthly (
    species, year, month, region,
    observation_count, individual_count,
    avg_latitude, avg_longitude, unique_locations
)
SELECT
    o.scientificname,
    o.year, o.month,
    CASE WHEN o.decimallatitude > 36 THEN 'Europe' ELSE 'Afrique' END,
    COUNT(*),
    COALESCE(SUM(o.individualcount), COUNT(*)),
    AVG(o.decimallatitude),
    AVG(o.decimallongitude),
    COUNT(DISTINCT (ROUND(o.decimallatitude, 1), ROUND(o.decimallongitude, 1)))
FROM occurrences o
WHERE o.scientificname IS NOT NULL AND o.year IS NOT NULL AND o.month IS NOT NULL
GROUP BY o.scientificname, o.year, o.month, 4;
"""

load_dotenv()

TOPIC = os.getenv("KAFKA_TOPIC", "bird-observations")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SINK_BATCH = int(os.getenv("KAFKA_SINK_BATCH", "10000"))
SINK_INTERVAL = int(os.getenv("KAFKA_SINK_INTERVAL", "10"))

STAGING_SQL = """
INSERT INTO staging_occurrences (
    gbifid, scientificname, eventdate, decimallatitude,
    decimallongitude, individualcount, locality, countrycode
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""

TRANSFORM_ALL_SQL = [
    _CLEAN_STAGING_SQL,
    _TRANSFORM_OCCURRENCES_SQL,
    _TRANSFORM_MIGRATION_MONTHLY_SQL,
]


class DuckDBSink:
    def __init__(self):
        self.buffer = []
        self.total_ingested = 0
        self._ensure_schema()

    def _connect(self):
        import duckdb
        con = duckdb.connect(DUCKDB_PATH)
        return con

    def _ensure_schema(self):
        con = self._connect()
        try:
            for ddl in (STAGING_DDL, OCCURRENCES_DDL, RPT_MIGRATION_MONTHLY_DDL):
                con.execute(ddl)
        finally:
            con.close()

    def write(self, msg):
        row = (
            msg.get("gbifid"),
            msg.get("scientificname"),
            msg.get("eventdate"),
            msg.get("decimallatitude"),
            msg.get("decimallongitude"),
            msg.get("individualcount", 1),
            msg.get("locality"),
            msg.get("countrycode"),
        )
        self.buffer.append(row)
        self.total_ingested += 1

    def flush(self):
        if not self.buffer:
            return 0
        con = self._connect()
        try:
            con.executemany(STAGING_SQL, self.buffer)
            count = len(self.buffer)
            self.buffer.clear()

            for sql in TRANSFORM_ALL_SQL:
                con.execute(sql)

            occ = con.execute("SELECT COUNT(*) FROM occurrences").fetchone()[0]
            rpt = con.execute("SELECT COUNT(*) FROM rpt_migration_monthly").fetchone()[0]
            print(f"  Sink: {count} flushed | occurrences={occ} | report={rpt}")
        finally:
            con.close()
        return count

    def report(self):
        con = self._connect()
        try:
            rows = con.execute("""
                SELECT species, year, month, region,
                       observation_count, individual_count
                FROM rpt_migration_monthly
                ORDER BY observation_count DESC
                LIMIT 5
            """).fetchall()
            if rows:
                print("  Top rapport mensuel:")
                for r in rows:
                    print(f"    {r[0][:40]:40s} {r[1]}-{r[2]:02d} {r[3]:8s} obs={r[4]} indiv={r[5]}")
        finally:
            con.close()

    def close(self):
        self.flush()
        self.report()
        print(f"Total ingéré: {self.total_ingested}")


def parse_message(msg_value):
    try:
        data = json.loads(msg_value.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None

    return {
        "gbifid": int(data.get("gbifid", 0)),
        "scientificname": str(data.get("scientificname", data.get("bird_name", ""))).strip(),
        "eventdate": str(data.get("eventdate", data.get("timestamp", ""))).strip(),
        "decimallatitude": float(data.get("decimallatitude", data.get("latitude", 0))),
        "decimallongitude": float(data.get("decimallongitude", data.get("longitude", 0))),
        "individualcount": int(data.get("individualcount", data.get("individualCount", 1))),
        "locality": data.get("locality"),
        "countrycode": data.get("countrycode"),
    }


def main():
    parser = argparse.ArgumentParser(description="Kafka consumer for bird observations")
    parser.add_argument("--group-id", default="birds-consumer")
    parser.add_argument("--batch", type=int, default=SINK_BATCH)
    parser.add_argument("--interval", type=int, default=SINK_INTERVAL)
    args = parser.parse_args()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=args.group_id,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: v,
    )

    sink = DuckDBSink()
    last_flush = time.time()
    msg_count = 0

    print(f"Kafka consumer ← {BOOTSTRAP_SERVERS} topic={TOPIC}")
    print(f"Flush: every {args.batch} msgs or {args.interval}s")

    try:
        for raw_msg in consumer:
            msg = parse_message(raw_msg.value)
            if msg is None or not msg.get("gbifid"):
                continue

            sink.write(msg)
            msg_count += 1
            now = time.time()

            if msg_count % args.batch == 0 or (now - last_flush) >= args.interval:
                sink.flush()
                last_flush = now

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        sink.close()
        consumer.close()


if __name__ == "__main__":
    main()
