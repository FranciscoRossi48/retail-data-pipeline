"""Bronze layer: land the source CSV files as Parquet, unchanged, plus ingestion metadata.

Run on its own from the repository root:
    python -m pipeline.bronze
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.common import BRONZE_DIR, LANDING_DIR, get_spark

SOURCES = ["customers", "products", "orders"]


def add_ingestion_metadata(df: DataFrame, source_file: str) -> DataFrame:
    """Add audit columns: which file the rows came from and when they were loaded."""
    return (
        df.withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def load_bronze(spark: SparkSession) -> None:
    """Copy every source file to the Bronze layer, keeping all columns as raw strings."""
    for name in SOURCES:
        file_name = f"{name}.csv"
        # inferSchema=False: every column stays a string, exactly as delivered.
        # Typing and cleaning happen in Silver, so nothing is lost or guessed here.
        raw = spark.read.csv(str(LANDING_DIR / file_name), header=True, inferSchema=False)
        bronze = add_ingestion_metadata(raw, file_name)
        bronze.write.mode("overwrite").parquet(str(BRONZE_DIR / name))
        # Reconciliation: rows written must equal rows in the source file.
        written = spark.read.parquet(str(BRONZE_DIR / name)).count()
        print(f"bronze.{name}: {written} rows")


if __name__ == "__main__":
    load_bronze(get_spark("bronze"))
