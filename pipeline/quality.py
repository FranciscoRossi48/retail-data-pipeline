"""Data quality checks, run after the Gold layer is built.

Each check returns the offending rows (empty DataFrame = check passed):
- ERROR: the model is wrong (e.g. duplicated keys would multiply revenue in joins) -> the run fails.
- WARN: the data needs attention but the model is still usable -> reported, the run continues.

Run on its own from the repository root:
    python -m pipeline.quality
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.common import BRONZE_DIR, GOLD_DIR, SILVER_DIR, get_spark

STANDARD_CODE = r"^\d{5}[A-Z]*$"  # 5 digits, optionally followed by letters
# Non-standard codes already reviewed and known to be real products (see docs/data_model.md).
KNOWN_NON_STANDARD_PRODUCTS = r"^(DCGS|PADS)"


# ---- Reusable checks: each one returns the offending rows -------------------------------

def duplicated_keys(df: DataFrame, key: str) -> DataFrame:
    """Key values that appear more than once (a dimension must have one row per key)."""
    return df.groupBy(key).count().filter(F.col("count") > 1)


def missing_in_dimension(fact: DataFrame, dimension: DataFrame, key: str) -> DataFrame:
    """Fact rows whose key has no row in the dimension (e.g. late-arriving dimension data)."""
    return fact.join(dimension.select(key), key, "left_anti")


def cast_failures(df: DataFrame, column: str, data_type: str) -> DataFrame:
    """Rows with a value that cast() silently turns into null (e.g. a letter in a number)."""
    return df.filter(F.col(column).isNotNull() & F.trim(column).cast(data_type).isNull())


def unclassified_codes(dim_product: DataFrame) -> DataFrame:
    """Non-standard codes treated as products but never reviewed: may be a new service code."""
    code = F.col("stock_code")
    return dim_product.filter(
        F.col("is_product") & ~code.rlike(STANDARD_CODE) & ~code.rlike(KNOWN_NON_STANDARD_PRODUCTS)
    )


# ---- The checks of this pipeline ---------------------------------------------------------

def run_quality_checks(spark: SparkSession) -> None:
    """Run every check, print a report and fail if any ERROR check finds rows."""
    def read(layer_dir, name):
        return spark.read.parquet(str(layer_dir / name))

    fact = read(GOLD_DIR, "fact_sales")
    dim_customer = read(GOLD_DIR, "dim_customer")
    dim_product = read(GOLD_DIR, "dim_product")
    dim_date = read(GOLD_DIR, "dim_date")
    bronze_orders = read(BRONZE_DIR, "orders")

    checks = [
        # Model integrity
        ("ERROR", "dim_customer: duplicated customer_id", duplicated_keys(dim_customer, "customer_id")),
        ("ERROR", "dim_product: duplicated stock_code", duplicated_keys(dim_product, "stock_code")),
        ("ERROR", "dim_date: duplicated date_key", duplicated_keys(dim_date, "date_key")),
        ("ERROR", "fact_sales: date_key missing in dim_date", missing_in_dimension(fact, dim_date, "date_key")),
        # Referential integrity: data arriving late (orders hourly, master data daily)
        ("WARN", "fact_sales: stock_code missing in dim_product (no price)",
         missing_in_dimension(fact, dim_product, "stock_code")),
        ("WARN", "fact_sales: customer_id missing in dim_customer",
         missing_in_dimension(fact, dim_customer, "customer_id")),
        # Rows left out of the model
        ("WARN", "silver.orders: unrecoverable invoice date (excluded from fact_sales)",
         read(SILVER_DIR, "orders").filter(F.col("invoice_ts").isNull())),
        # Values lost when typing (cast returns null instead of failing)
        ("WARN", "bronze.orders: non-integer Quantity", cast_failures(bronze_orders, "Quantity", "int")),
        ("WARN", "bronze.orders: non-integer CustomerID", cast_failures(bronze_orders, "CustomerID", "int")),
        ("WARN", "bronze.customers: non-integer CustomerID",
         cast_failures(read(BRONZE_DIR, "customers"), "CustomerID", "int")),
        ("WARN", "bronze.products: non-numeric UnitPrice",
         cast_failures(read(BRONZE_DIR, "products"), "UnitPrice", "decimal(12,2)")),
        # New codes that may need to be classified as services
        ("WARN", "dim_product: unclassified non-standard stock_code", unclassified_codes(dim_product)),
    ]

    errors = 0
    for severity, name, offending in checks:
        count = offending.count()
        status = "OK" if count == 0 else severity
        print(f"[{status:5}] {name}: {count}")
        if count:
            offending.show(5, truncate=False)
            errors += severity == "ERROR"
    if errors:
        raise RuntimeError(f"{errors} data quality check(s) failed with severity ERROR")


if __name__ == "__main__":
    run_quality_checks(get_spark("quality"))
