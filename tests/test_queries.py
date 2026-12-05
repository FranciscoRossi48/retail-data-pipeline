"""Tests for the analytic queries: they run the real .sql files on small in-memory tables."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from datetime import date
from decimal import Decimal

from pipeline.analytics import QUERIES_DIR, run_query

PRICE_DROP_QUERY = QUERIES_DIR / "04_top3_price_drop_last_month.sql"


def make_dim_product(spark, rows):
    spark.createDataFrame(
        rows, "stock_code string, description string, unit_price decimal(12,2), is_product boolean"
    ).createOrReplaceTempView("dim_product")


def make_snapshots(spark, rows):
    spark.createDataFrame(
        rows, "stock_code string, snapshot_date date, unit_price decimal(12,2)"
    ).createOrReplaceTempView("fact_product_price_snapshot")


def test_top10_countries_excludes_unknown_member(spark):
    spark.createDataFrame(
        [(-1, "Unknown", False), (1, "France", False), (2, "France", False), (3, "Spain", False)],
        "customer_id int, country string, has_multiple_countries boolean",
    ).createOrReplaceTempView("dim_customer")

    result = run_query(spark, QUERIES_DIR / "01_top10_countries_by_customers.sql").collect()

    assert [tuple(r) for r in result] == [("France", 2), ("Spain", 1)]


def test_price_drop_compares_window_start_with_latest_snapshot(spark):
    make_dim_product(spark, [
        ("A", "PRODUCT A", Decimal("1.00"), True),
        ("B", "PRODUCT B", Decimal("2.00"), True),
        ("C", "PRODUCT C", Decimal("1.00"), True),
        ("D", "PRODUCT D", Decimal("3.00"), True),
        ("E", "PRODUCT E", Decimal("4.00"), True),
        ("POST", "POSTAGE", Decimal("0.10"), False),
    ])
    old, start, latest = date(2026, 10, 1), date(2026, 11, 10), date(2026, 12, 5)
    make_snapshots(spark, [
        # outside the 30-day window: must be ignored (A would otherwise show a drop of 9.00)
        ("A", old, Decimal("10.00")),
        ("A", start, Decimal("1.00")), ("A", latest, Decimal("1.00")),     # no change
        ("B", start, Decimal("5.00")), ("B", latest, Decimal("2.00")),     # drop 3.00
        ("C", start, Decimal("0.50")), ("C", latest, Decimal("1.00")),     # price rise
        ("D", start, Decimal("4.00")), ("D", latest, Decimal("3.00")),     # drop 1.00
        ("E", start, Decimal("6.00")), ("E", latest, Decimal("4.00")),     # drop 2.00
        ("POST", start, Decimal("9.00")), ("POST", latest, Decimal("0.10")),  # service: excluded
    ])

    result = run_query(spark, PRICE_DROP_QUERY).collect()

    assert [(r.stock_code, r.price_drop) for r in result] == [
        ("B", Decimal("3.00")),
        ("E", Decimal("2.00")),
        ("D", Decimal("1.00")),
    ]


def test_price_drop_returns_nothing_with_a_single_snapshot(spark):
    make_dim_product(spark, [("B", "PRODUCT B", Decimal("2.00"), True)])
    make_snapshots(spark, [("B", date(2026, 12, 5), Decimal("2.00"))])

    assert run_query(spark, PRICE_DROP_QUERY).count() == 0
