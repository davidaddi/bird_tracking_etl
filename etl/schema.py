COLUMNS = [
    "gbifid", "occurrenceid", "basisofrecord", "scientificname",
    "species", "genus", "family", "taxonorder", "taxonclass",
    "phylum", "kingdom", "decimallatitude", "decimallongitude",
    "eventdate", "year", "month", "day", "countrycode",
    "locality", "coordinateuncertaintyinmeters", "individualcount",
]

COLS_DDL = ", ".join(
    f"{c} DOUBLE" if c in ("decimallatitude", "decimallongitude", "coordinateuncertaintyinmeters")
    else f"{c} BIGINT" if c in ("gbifid", "individualcount")
    else f"{c} SMALLINT" if c in ("year", "month", "day")
    else f"{c} DATE" if c == "eventdate"
    else f"{c} VARCHAR"
    for c in COLUMNS
)

STAGING_DDL = """
CREATE TABLE IF NOT EXISTS staging_occurrences (
    gbifid VARCHAR,
    occurrenceid VARCHAR,
    basisofrecord VARCHAR,
    scientificname VARCHAR,
    species VARCHAR,
    genus VARCHAR,
    family VARCHAR,
    taxonorder VARCHAR,
    taxonclass VARCHAR,
    phylum VARCHAR,
    kingdom VARCHAR,
    decimallatitude VARCHAR,
    decimallongitude VARCHAR,
    eventdate VARCHAR,
    year VARCHAR,
    month VARCHAR,
    day VARCHAR,
    countrycode VARCHAR,
    locality VARCHAR,
    coordinateuncertaintyinmeters VARCHAR,
    individualcount VARCHAR,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""

OCCURRENCES_DDL = f"""
CREATE TABLE IF NOT EXISTS occurrences (
    {COLS_DDL},
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (gbifid)
);
"""

RPT_MIGRATION_MONTHLY_DDL = """
CREATE TABLE IF NOT EXISTS rpt_migration_monthly (
    species VARCHAR,
    year SMALLINT,
    month SMALLINT,
    region VARCHAR,
    observation_count BIGINT,
    individual_count BIGINT,
    avg_latitude DOUBLE,
    avg_longitude DOUBLE,
    unique_locations BIGINT,
    refreshed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (species, year, month, region)
);
"""

GET_MAX_DATE = "SELECT MAX(eventdate) FROM occurrences"

BATCH_STATE_DDL = """
CREATE TABLE IF NOT EXISTS batch_state (
    last_processed_date DATE
);
"""

REBUILD_MIGRATION_MONTHLY_SQL = """
DELETE FROM rpt_migration_monthly;
INSERT INTO rpt_migration_monthly (
    species, year, month, region,
    observation_count, individual_count,
    avg_latitude, avg_longitude, unique_locations
)
SELECT
    o.scientificname,
    o.year, o.month,
    CASE WHEN o.decimallatitude > 36 THEN 'Europe' ELSE 'Afrique' END AS region,
    COUNT(*),
    COALESCE(SUM(o.individualcount), COUNT(*)),
    AVG(o.decimallatitude),
    AVG(o.decimallongitude),
    COUNT(DISTINCT (ROUND(o.decimallatitude, 1), ROUND(o.decimallongitude, 1)))
FROM occurrences o
WHERE o.scientificname IS NOT NULL
  AND o.year IS NOT NULL
  AND o.month IS NOT NULL
  AND o.decimallatitude IS NOT NULL
GROUP BY o.scientificname, o.year, o.month, region;
"""
