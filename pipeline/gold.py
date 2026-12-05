"""Gold layer: the dimensional model (star schema) described in docs/data_model.md.

Run on its own from the repository root:
    python -m pipeline.gold
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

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
