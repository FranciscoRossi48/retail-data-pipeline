"""Silver layer: typed and cleaned versions of the source tables.

Silver keeps the shape of each source (one row per valid source record); building the
dimensional model (one row per customer / product, Unknown members...) is done in Gold.
Rule numbers (#n) refer to docs/data_model.md.

Run on its own from the repository root:
    python -m pipeline.silver
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Window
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


def clean_products(bronze: DataFrame) -> DataFrame:
    """Typed products with a description-quality tier, used in Gold to pick one row per code (#1-#3)."""
    trimmed_description = F.trim("Description")
    products = bronze.select(
        # Same normalisation as in orders, so that the codes match (#9).
        F.upper(F.trim("StockCode")).alias("stock_code"),
        # Empty descriptions are treated like missing ones.
        F.when(trimmed_description != "", trimmed_description).alias("description"),
        # Money as decimal, never double: exact values, no binary rounding errors.
        F.trim("UnitPrice").cast("decimal(12,2)").alias("unit_price"),
    )
    description = F.col("description")
    return products.withColumn(
        "description_tier",
        # 1 = upper case with at least one letter (regular catalogue entry)
        # 2 = any other description (manual notes such as "damaged", "?")
        # 3 = no description
        F.when(description.isNull(), 3)
        .when((description == F.upper(description)) & description.rlike("[A-Z]"), 1)
        .otherwise(2),
    )


ORDER_COLUMNS = ["InvoiceNo", "StockCode", "Quantity", "InvoiceDate", "CustomerID"]


def clean_orders(bronze: DataFrame) -> DataFrame:
    """Deduplicated, typed order lines with recovered dates and a line type (#4, #5, #8, #9)."""
    orders = (
        # Exact duplicates are load errors (#4). The subset ignores the audit columns,
        # so a line delivered twice in two different files is also caught.
        bronze.dropDuplicates(ORDER_COLUMNS)
        .select(
            F.trim("InvoiceNo").alias("invoice_no"),
            F.upper(F.trim("StockCode")).alias("stock_code"),  # same as in products (#9)
            F.trim("Quantity").cast("int").alias("quantity"),
            # Explicit format; invalid dates (e.g. minute 90) become null instead of failing.
            F.to_timestamp(F.trim("InvoiceDate"), "M/d/yyyy H:mm").alias("invoice_ts"),
            F.trim("CustomerID").cast("int").alias("customer_id"),  # null = no customer (#6)
        )
    )

    # An invoice is a single event: a missing date is taken from the other lines of the
    # same invoice (#8). min() ignores nulls; if no line has a date, it stays null.
    same_invoice = Window.partitionBy("invoice_no")
    orders = orders.withColumn(
        "invoice_ts", F.coalesce("invoice_ts", F.min("invoice_ts").over(same_invoice))
    )

    # What kind of line this is (#5). Order matters: the first true condition wins.
    return orders.withColumn(
        "line_type",
        F.when(F.col("invoice_no").startswith("C"), "cancellation")
        .when(F.col("invoice_no").startswith("A"), "bad_debt")
        .when(F.col("quantity") < 0, "adjustment")  # negative without C: stock adjustment
        .otherwise("sale"),
    )


def load_silver(spark: SparkSession) -> None:
    """Read each Bronze table, clean it and write it to the Silver layer."""
    steps = {
        "customers": clean_customers,
        "products": clean_products,
        "orders": clean_orders,
    }
    for name, clean in steps.items():
        silver = clean(spark.read.parquet(str(BRONZE_DIR / name)))
        silver.write.mode("overwrite").parquet(str(SILVER_DIR / name))
        written = spark.read.parquet(str(SILVER_DIR / name)).count()
        print(f"silver.{name}: {written} rows")


if __name__ == "__main__":
    load_silver(get_spark("silver"))
