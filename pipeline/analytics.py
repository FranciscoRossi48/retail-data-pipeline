"""Run the analytic queries (queries/*.sql, Spark SQL) on the Gold layer and print the results.

Run from the repository root, after the pipeline:
    python -m pipeline.analytics
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from pipeline.common import GOLD_DIR, REPO_ROOT, get_spark

QUERIES_DIR = REPO_ROOT / "queries"
GOLD_TABLES = ["dim_customer", "dim_product", "dim_date", "fact_sales", "fact_product_price_snapshot"]


def register_gold_views(spark: SparkSession) -> None:
    """Expose every Gold table to Spark SQL under its own name."""
    for table in GOLD_TABLES:
        spark.read.parquet(str(GOLD_DIR / table)).createOrReplaceTempView(table)


def run_query(spark: SparkSession, query_file: Path) -> DataFrame:
    """Run one .sql file (a single SELECT statement) and return its result."""
    return spark.sql(query_file.read_text())


def main() -> None:
    spark = get_spark("analytics")
    register_gold_views(spark)
    for query_file in sorted(QUERIES_DIR.glob("*.sql")):
        print(f"== {query_file.name}")
        run_query(spark, query_file).show(50, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
