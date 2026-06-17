from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, ShortType

STAGING_COLS = [
    "gbifid", "occurrenceid", "basisofrecord", "scientificname", "species",
    "genus", "family", "taxonorder", "taxonclass", "phylum", "kingdom",
    "decimallatitude", "decimallongitude", "eventdate", "year", "month", "day",
    "countrycode", "locality", "coordinateuncertaintyinmeters", "individualcount",
]


def _lowercase_columns(df):
    return df.toDF(*[c.lower() for c in df.columns])


def clean_staging(df):
    """Lowercase columns, resolve scientificname, select staging cols, deduplicate by gbifid."""
    df = _lowercase_columns(df)

    if "species" in df.columns and "scientificname" not in df.columns:
        df = df.withColumnRenamed("species", "scientificname")
    elif "species" in df.columns:
        df = df.withColumn(
            "scientificname",
            F.coalesce(
                F.when(F.trim(F.col("scientificname")) != "", F.col("scientificname")),
                F.col("species"),
            ),
        )

    # `order` et `class` sont des mots réservés SQL — le CSV les nomme ainsi
    for src, dst in [("order", "taxonorder"), ("class", "taxonclass")]:
        if src in df.columns and dst not in df.columns:
            df = df.withColumnRenamed(src, dst)

    available = [c for c in STAGING_COLS if c in df.columns]
    df = df.select(available)

    df = df.filter(F.col("gbifid").isNotNull() & (F.trim(F.col("gbifid")) != ""))
    df = df.dropDuplicates(["gbifid"])
    return df


def transform_occurrences(df):
    """Cast types, fill year/month/day from eventdate, filter rows without a species name."""
    # try_cast retourne NULL pour les formats invalides (ex: "2024-01-01/2024-01-02")
    df = df.withColumn(
        "eventdate",
        F.expr("try_cast(eventdate as date)"),
    )

    df = (
        df
        .withColumn("gbifid",
            F.coalesce(F.col("gbifid").cast(LongType()), F.lit(0).cast(LongType())),
        )
        .withColumn("scientificname",
            F.when(
                F.col("scientificname").isNotNull() & (F.trim(F.col("scientificname")) != ""),
                F.trim(F.col("scientificname")),
            ),
        )
        .withColumn("taxonorder",
            F.when(
                F.col("taxonorder").isNotNull() & (F.trim(F.col("taxonorder")) != ""),
                F.trim(F.col("taxonorder")),
            ),
        )
        .withColumn("decimallatitude", F.col("decimallatitude").cast(DoubleType()))
        .withColumn("decimallongitude", F.col("decimallongitude").cast(DoubleType()))
        .withColumn("year",
            F.coalesce(
                F.col("year").cast(ShortType()),
                F.year(F.col("eventdate")).cast(ShortType()),
            ),
        )
        .withColumn("month",
            F.coalesce(
                F.col("month").cast(ShortType()),
                F.month(F.col("eventdate")).cast(ShortType()),
            ),
        )
        .withColumn("day",
            F.coalesce(
                F.col("day").cast(ShortType()),
                F.dayofmonth(F.col("eventdate")).cast(ShortType()),
            ),
        )
        .withColumn("coordinateuncertaintyinmeters",
            F.col("coordinateuncertaintyinmeters").cast(DoubleType()),
        )
        .withColumn("individualcount", F.col("individualcount").cast(LongType()))
        .filter(F.col("scientificname").isNotNull())
    )

    return df


def transform_migration_monthly(df):
    """Aggregate occurrences into a monthly migration summary per region."""
    df = df.withColumn(
        "region",
        F.when(F.col("decimallatitude") > 36, "Europe")
         .when(F.col("decimallatitude") <= 36, "Afrique")
         .otherwise("Inconnu"),
    )

    agg = df.groupBy("scientificname", "year", "month", "region").agg(
        F.count("*").alias("observation_count"),
        F.sum("individualcount").alias("_sum_individual"),
        F.avg("decimallatitude").alias("avg_latitude"),
        F.avg("decimallongitude").alias("avg_longitude"),
        F.countDistinct(
            F.round(F.col("decimallatitude"), 1),
            F.round(F.col("decimallongitude"), 1),
        ).alias("unique_locations"),
    )

    agg = (
        agg
        .withColumn(
            "individual_count",
            F.coalesce(F.col("_sum_individual"), F.col("observation_count")),
        )
        .drop("_sum_individual")
        .withColumnRenamed("scientificname", "species")
    )

    return agg
