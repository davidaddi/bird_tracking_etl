from pyspark.sql import SparkSession
from pyspark.sql.functions import col, min as spark_min, max as spark_max, expr
from config import GBIF_FILE


def get_spark():
    return (
        SparkSession.builder
        .appName("BirdsTracking")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def extract(date_from=None, date_to=None):
    spark = get_spark()

    if GBIF_FILE.endswith(".parquet"):
        df = spark.read.parquet(GBIF_FILE)
    else:
        df = (
            spark.read
            .option("delimiter", "\t")
            .option("header", "true")
            .csv(GBIF_FILE)
        )

    if date_from and date_to:
        df = df.filter((col("eventdate") >= date_from) & (col("eventdate") < date_to))

    return df


def get_min_max_dates():
    spark = get_spark()

    if GBIF_FILE.endswith(".parquet"):
        df = spark.read.parquet(GBIF_FILE)
    else:
        df = (
            spark.read
            .option("delimiter", "\t")
            .option("header", "true")
            .csv(GBIF_FILE)
        )

    # try_cast filtre les valeurs non parsables ("2026", "2026-01-01/2026-01-02", etc.)
    row = (
        df
        .select(expr("try_cast(eventdate as date)").alias("d"))
        .filter(col("d").isNotNull())
        .agg(
            spark_min("d").alias("min_date"),
            spark_max("d").alias("max_date"),
        )
        .first()
    )

    return (row["min_date"], row["max_date"]) if row else (None, None)
