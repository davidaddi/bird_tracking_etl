import shutil
import tempfile
import duckdb
from config import DUCKDB_PATH
from etl.schema import (
    COLUMNS,
    STAGING_DDL, OCCURRENCES_DDL, RPT_MIGRATION_MONTHLY_DDL, BATCH_STATE_DDL,
)

RPT_COLS = [
    "species", "year", "month", "region",
    "observation_count", "individual_count",
    "avg_latitude", "avg_longitude", "unique_locations",
]


def ensure_schemas(con):
    for ddl in [STAGING_DDL, OCCURRENCES_DDL, RPT_MIGRATION_MONTHLY_DDL, BATCH_STATE_DDL]:
        con.execute(ddl)


def get_batch_watermark(con):
    """Date jusqu'où le batch a déjà traité (indépendant du streaming)."""
    row = con.execute("SELECT last_processed_date FROM batch_state LIMIT 1").fetchone()
    return row[0] if row else None


def set_batch_watermark(con, date):
    con.execute("DELETE FROM batch_state")
    con.execute("INSERT INTO batch_state VALUES (?)", [str(date)])


def _write_to_duckdb(spark_df, table, col_list, con, truncate=False):
    available = [c for c in col_list if c in spark_df.columns]
    tmp_dir = tempfile.mkdtemp(prefix="birds_")
    try:
        spark_df.select(available).write.mode("overwrite").parquet(tmp_dir)
        if truncate:
            con.execute(f"DELETE FROM {table}")
        cols = ", ".join(available)
        con.execute(
            f"INSERT OR REPLACE INTO {table} ({cols}) "
            f"SELECT {cols} FROM read_parquet('{tmp_dir}/*.parquet')"
        )
        return con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def load_occurrences(spark_df):
    con = duckdb.connect(DUCKDB_PATH)
    ensure_schemas(con)
    count = _write_to_duckdb(spark_df, "occurrences", COLUMNS, con)
    con.close()
    return count
