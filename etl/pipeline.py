import logging
from datetime import datetime, timedelta

import duckdb

from config import BATCH_DAYS, DUCKDB_PATH
from etl.extract import extract, get_min_max_dates
from etl.transform import clean_staging, transform_occurrences
from etl.load import (
    load_occurrences, ensure_schemas,
    get_batch_watermark, set_batch_watermark,
)
from etl.schema import REBUILD_MIGRATION_MONTHLY_SQL

logger = logging.getLogger(__name__)


def run(date_from, date_to):
    logger.info("Extraction GBIF %s → %s", date_from, date_to)
    df_raw = extract(date_from=date_from, date_to=date_to)

    df_clean = clean_staging(df_raw)
    df_occ = transform_occurrences(df_clean)

    occ_count = load_occurrences(df_occ)
    logger.info("Occurrences chargées: %d lignes total", occ_count)

    con = duckdb.connect(DUCKDB_PATH)
    ensure_schemas(con)
    con.execute(REBUILD_MIGRATION_MONTHLY_SQL)
    rpt_count = con.execute("SELECT COUNT(*) FROM rpt_migration_monthly").fetchone()[0]
    set_batch_watermark(con, date_to)
    con.close()
    logger.info("Rapport migration mensuel: %d lignes", rpt_count)

    return {"occurrences": occ_count, "report": rpt_count}


def run_next_batch():
    con = duckdb.connect(DUCKDB_PATH)
    ensure_schemas(con)
    last = get_batch_watermark(con)
    con.close()

    if last is None:
        src_min, src_max = get_min_max_dates()
        if src_min is None:
            logger.warning("Aucune donnée source trouvée")
            return {"occurrences": 0, "report": 0}
        date_from = src_min if isinstance(src_min, datetime) else datetime.combine(src_min, datetime.min.time())
        logger.info("Première exécution, départ le %s (min CSV)", date_from.date())
    else:
        last_dt = last if isinstance(last, datetime) else datetime.combine(last, datetime.min.time())
        date_from = last_dt + timedelta(days=1)
        logger.info("Reprise le %s", date_from.date())

    date_to = date_from + timedelta(days=BATCH_DAYS)
    return run(
        date_from=str(date_from.date()),
        date_to=str(date_to.date()),
    )
