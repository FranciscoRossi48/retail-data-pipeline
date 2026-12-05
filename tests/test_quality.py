"""Tests for the data quality checks."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pipeline.quality import cast_failures, duplicated_keys, missing_in_dimension, unclassified_codes


def test_duplicated_keys(spark):
    df = spark.createDataFrame([(1,), (2,), (2,)], "customer_id int")
    assert [r.customer_id for r in duplicated_keys(df, "customer_id").collect()] == [2]


def test_missing_in_dimension_finds_late_arriving_keys(spark):
    fact = spark.createDataFrame([("85123A",), ("NEW01",)], "stock_code string")
    dim = spark.createDataFrame([("85123A",)], "stock_code string")
    assert [r.stock_code for r in missing_in_dimension(fact, dim, "stock_code").collect()] == ["NEW01"]


def test_cast_failures_ignores_nulls_and_valid_values(spark):
    df = spark.createDataFrame([("6",), (" 12 ",), (None,), ("six",)], "Quantity string")
    assert [r.Quantity for r in cast_failures(df, "Quantity", "int").collect()] == ["six"]


def test_unclassified_codes_flags_only_new_non_standard_products(spark):
    dim = spark.createDataFrame(
        [
            ("85123A", True),     # standard code
            ("DCGS0070", True),   # known non-standard product
            ("POST", False),      # already classified as a service
            ("ADMINFEE", True),   # new code: may be a service
        ],
        "stock_code string, is_product boolean",
    )
    assert [r.stock_code for r in unclassified_codes(dim).collect()] == ["ADMINFEE"]
