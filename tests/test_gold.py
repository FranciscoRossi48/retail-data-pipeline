"""Tests for the Gold layer."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from datetime import date, datetime
from decimal import Decimal

from pipeline.gold import build_dim_customer, build_dim_date, build_dim_product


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
