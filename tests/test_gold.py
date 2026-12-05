"""Tests for the Gold layer."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from datetime import date, datetime
from decimal import Decimal

from pipeline.gold import (
    build_dim_customer,
    build_dim_date,
    build_dim_product,
    build_fact_sales,
    build_price_snapshot,
)


def test_dim_customer_one_row_per_customer_plus_unknown(spark):
    customers = spark.createDataFrame(
        [(12346, "United Kingdom"), (12348, "Cyprus"), (12348, "Austria")],
        "customer_id int, country string",
    )

    result = build_dim_customer(customers)

    assert sorted(tuple(r) for r in result.collect()) == [
        (-1, "Unknown", False),
        (12346, "United Kingdom", False),
        (12348, "Austria", True),  # first country alphabetically
    ]


def test_dim_product_picks_best_row_and_flags_services(spark):
    products = spark.createDataFrame(
        [
            ("20713", "check", Decimal("4.00"), 2),
            ("20713", "JUMBO BAG OWLS", Decimal("1.50"), 1),         # best tier wins
            ("20713", "JUMBO BAG OWLS", Decimal("2.10"), 1),         # ...and highest price in it
            ("22999", None, Decimal("3.00"), 3),                    # only a null description
            ("POST", "POSTAGE", Decimal("1.40"), 1),                 # service
            ("GIFT_0001_10", "Gift Voucher", Decimal("8.50"), 2),   # voucher
            ("DCGS0070", "CAMOUFLAGE DOG COLLAR", Decimal("2.00"), 1),  # real product
        ],
        "stock_code string, description string, unit_price decimal(12,2), description_tier int",
    )

    result = build_dim_product(products)

    assert sorted(tuple(r) for r in result.collect()) == [
        ("20713", "JUMBO BAG OWLS", Decimal("2.10"), True),
        ("22999", "Unknown", Decimal("3.00"), True),
        ("DCGS0070", "CAMOUFLAGE DOG COLLAR", Decimal("2.00"), True),
        ("GIFT_0001_10", "Gift Voucher", Decimal("8.50"), False),
        ("POST", "POSTAGE", Decimal("1.40"), False),
    ]


def test_dim_date_covers_every_day_of_the_range(spark):
    orders = spark.createDataFrame(
        [(datetime(2010, 12, 31, 17, 0),), (datetime(2011, 1, 3, 9, 30),)],
        "invoice_ts timestamp",
    )

    result = build_dim_date(orders).orderBy("date").collect()

    assert [r.date for r in result] == [
        date(2010, 12, 31), date(2011, 1, 1), date(2011, 1, 2), date(2011, 1, 3)  # no gaps
    ]
    first = result[0]  # Friday 31 December 2010
    assert (first.date_key, first.year, first.month, first.year_month, first.day_of_week) == (
        20101231, 2010, 12, "2010-12", 5
    )
    assert result[-1].day_of_week == 1  # Monday 3 January 2011


def test_fact_sales_keeps_sales_and_cancellations_with_net_revenue(spark):
    orders = spark.createDataFrame(
        [
            ("536365", "85123A", 6, datetime(2010, 12, 1, 8, 26), 17850, "sale"),
            ("C536379", "85123A", -2, datetime(2010, 12, 1, 9, 41), 17850, "cancellation"),
            ("536366", "22633", 3, datetime(2010, 12, 1, 8, 28), None, "sale"),      # no customer
            ("536367", "99999", 1, datetime(2010, 12, 1, 8, 30), 12345, "sale"),     # unknown product
            ("536368", "22633", -5, datetime(2010, 12, 1, 8, 31), None, "adjustment"),  # not a sale
            ("A563185", "B", 1, datetime(2011, 8, 12, 14, 50), None, "bad_debt"),       # not a sale
            ("536999", "22633", 1, None, 12345, "sale"),                                # no date
        ],
        "invoice_no string, stock_code string, quantity int, invoice_ts timestamp,"
        " customer_id int, line_type string",
    )
    dim_product = spark.createDataFrame(
        [("85123A", "WHITE HANGING HEART", Decimal("2.55"), True),
         ("22633", "HAND WARMER", Decimal("1.85"), True)],
        "stock_code string, description string, unit_price decimal(12,2), is_product boolean",
    )

    result = build_fact_sales(orders, dim_product)

    assert sorted(tuple(r) for r in result.collect()) == [
        ("536365", "85123A", 17850, 20101201, datetime(2010, 12, 1, 8, 26), 6,
         Decimal("2.55"), Decimal("15.30"), False),
        ("536366", "22633", -1, 20101201, datetime(2010, 12, 1, 8, 28), 3,
         Decimal("1.85"), Decimal("5.55"), False),
        ("536367", "99999", 12345, 20101201, datetime(2010, 12, 1, 8, 30), 1,
         None, None, False),  # kept, not silently dropped
        ("C536379", "85123A", 17850, 20101201, datetime(2010, 12, 1, 9, 41), -2,
         Decimal("2.55"), Decimal("-5.10"), True),
    ]


def test_price_snapshot_stamps_every_product_with_the_load_date(spark):
    dim_product = spark.createDataFrame(
        [("85123A", "WHITE HANGING HEART", Decimal("2.55"), True)],
        "stock_code string, description string, unit_price decimal(12,2), is_product boolean",
    )

    result = build_price_snapshot(dim_product, date(2026, 12, 7))

    assert [tuple(r) for r in result.collect()] == [("85123A", date(2026, 12, 7), Decimal("2.55"))]
