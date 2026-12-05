"""Silver layer: typed and cleaned versions of the source tables.

Silver keeps the shape of each source (one row per valid source record); building the
dimensional model (one row per customer / product, Unknown members...) is done in Gold.
Rule numbers (#n) refer to docs/data_model.md.

Run on its own from the repository root:
    python -m pipeline.silver
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.common import BRONZE_DIR, SILVER_DIR, get_spark


def clean_customers(bronze: DataFrame) -> DataFrame:
    """Typed customers; rows without a valid ID are dropped (#7)."""
    return (
        bronze.select(
            # cast() returns null for non-numeric values instead of failing.
            F.trim("CustomerID").cast("int").alias("customer_id"),
            F.trim("Country").alias("country"),
        )
        # Drops the 9 null IDs (and any non-numeric one): they cannot be linked to an order.
        .filter(F.col("customer_id").isNotNull())
    )


def load_silver(spark: SparkSession) -> None:
    """Read each Bronze table, clean it and write it to the Silver layer."""
    steps = {
        "customers": clean_customers,
    }
    for name, clean in steps.items():
        silver = clean(spark.read.parquet(str(BRONZE_DIR / name)))
        silver.write.mode("overwrite").parquet(str(SILVER_DIR / name))
        written = spark.read.parquet(str(SILVER_DIR / name)).count()
        print(f"silver.{name}: {written} rows")


if __name__ == "__main__":
    load_silver(get_spark("silver"))
