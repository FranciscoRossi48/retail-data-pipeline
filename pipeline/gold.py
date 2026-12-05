"""Gold layer: the dimensional model (star schema) described in docs/data_model.md.

Run on its own from the repository root:
    python -m pipeline.gold
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline.common import GOLD_DIR, SILVER_DIR, get_spark

UNKNOWN_CUSTOMER_ID = -1

# Codes that are services or accounting entries, not merchandise (postage, fees, discounts...).
# An explicit list rather than a pattern: "not five digits" would also flag real products
# such as DCGS0070 (dog collar) or PADS. New codes are caught by a data quality rule.
SERVICE_CODES = ["POST", "DOT", "C2", "M", "D", "B", "S", "BANK CHARGES", "AMAZONFEE", "CRUK"]
GIFT_VOUCHER_PREFIX = "GIFT_0001_"


def build_dim_customer(customers: DataFrame) -> DataFrame:
    """One row per customer, plus the Unknown member for sales without customer (#6, #7)."""
    dim = customers.groupBy("customer_id").agg(
        # Customers with two countries: keep the first alphabetically (arbitrary but deterministic).
        F.min("country").alias("country"),
        (F.countDistinct("country") > 1).alias("has_multiple_countries"),
    )
    unknown = customers.sparkSession.createDataFrame(
        [(UNKNOWN_CUSTOMER_ID, "Unknown", False)], dim.schema
    )
    return dim.unionByName(unknown)


def build_dim_product(products: DataFrame) -> DataFrame:
    """One row per product: the most trustworthy source row (#1-#3), flagged as product or service."""
    best_first = Window.partitionBy("stock_code").orderBy(
        F.col("description_tier").asc(),  # best description first
        F.col("unit_price").desc(),       # tie: highest price
        F.col("description").asc(),       # last tie-breaker, so the result is always the same
    )
    best = (
        products.withColumn("rank", F.row_number().over(best_first))
        .filter(F.col("rank") == 1)
    )
    is_service = F.col("stock_code").isin(SERVICE_CODES) | F.col("stock_code").startswith(
        GIFT_VOUCHER_PREFIX
    )
    return best.select(
        "stock_code",
        F.coalesce("description", F.lit("Unknown")).alias("description"),
        "unit_price",
        (~is_service).alias("is_product"),
    )


def build_dim_date(orders: DataFrame) -> DataFrame:
    """One row per calendar day between the first and the last order date (no gaps)."""
    bounds = orders.agg(
        F.min(F.to_date("invoice_ts")).alias("first_day"),
        F.max(F.to_date("invoice_ts")).alias("last_day"),
    )
    # sequence() builds the list of all days in the range; explode() turns it into one row per day.
    days = bounds.select(F.explode(F.sequence("first_day", "last_day")).alias("date"))
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        # ISO day of week: 1 = Monday ... 7 = Sunday (Spark's dayofweek() starts on Sunday).
        ((F.dayofweek("date") + 5) % 7 + 1).alias("day_of_week"),
    )


def build_fact_sales(orders: DataFrame, dim_product: DataFrame) -> DataFrame:
    """One row per invoice line: sales and cancellations, with price and net revenue (#5, #6, #8)."""
    sales = orders.filter(
        F.col("line_type").isin("sale", "cancellation")  # adjustments and bad debt are not sales
        & F.col("invoice_ts").isNotNull()                # unrecoverable dates are left out (#8)
    )
    # Left join: a line whose product is missing is kept (with null price) instead of
    # silently disappearing; the data quality checks report it.
    priced = sales.join(dim_product.select("stock_code", "unit_price"), "stock_code", "left")
    return priced.select(
        "invoice_no",
        "stock_code",
        F.coalesce("customer_id", F.lit(UNKNOWN_CUSTOMER_ID)).alias("customer_id"),
        F.date_format("invoice_ts", "yyyyMMdd").cast("int").alias("date_key"),
        "invoice_ts",
        "quantity",
        "unit_price",
        # Negative for cancellations, so summing revenue gives net revenue.
        (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)").alias("revenue"),
        (F.col("line_type") == "cancellation").alias("is_cancellation"),
    )


def build_price_snapshot(dim_product: DataFrame, snapshot_date: date) -> DataFrame:
    """Today's price of every product, to be appended to the price history (periodic snapshot)."""
    return dim_product.select("stock_code", F.lit(snapshot_date).alias("snapshot_date"), "unit_price")


def load_gold(spark: SparkSession, snapshot_date: date) -> None:
    """Build the dimensional model from Silver and write it to the Gold layer."""
    customers = spark.read.parquet(str(SILVER_DIR / "customers"))
    products = spark.read.parquet(str(SILVER_DIR / "products"))
    orders = spark.read.parquet(str(SILVER_DIR / "orders"))

    dim_product = build_dim_product(products)
    tables = {
        "dim_customer": build_dim_customer(customers),
        "dim_product": dim_product,
        "dim_date": build_dim_date(orders),
        "fact_sales": build_fact_sales(orders, dim_product),
    }
    # Full rebuild: re-running gives the same result (idempotent).
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(GOLD_DIR / name))

    # The price history must survive every run: one partition per snapshot date.
    # Dynamic partition overwrite replaces only today's partition, so re-running the
    # same day does not duplicate rows, and older snapshots are kept.
    (
        build_price_snapshot(dim_product, snapshot_date)
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("snapshot_date")
        .parquet(str(GOLD_DIR / "fact_product_price_snapshot"))
    )

    for name in [*tables, "fact_product_price_snapshot"]:
        print(f"gold.{name}: {spark.read.parquet(str(GOLD_DIR / name)).count()} rows")


if __name__ == "__main__":
    load_gold(get_spark("gold"), snapshot_date=date.today())
