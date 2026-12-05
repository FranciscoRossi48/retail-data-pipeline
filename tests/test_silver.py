"""Tests for the Silver layer."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from datetime import datetime
from decimal import Decimal

from pipeline.silver import clean_customers, clean_orders, clean_products


def test_clean_customers_types_trims_and_drops_invalid_ids(spark):
    bronze = spark.createDataFrame(
        [
            ("12346", "United Kingdom"),
            (" 12347 ", " Iceland "),   # surrounding spaces
            (None, "France"),           # null ID
            ("abc", "Spain"),           # non-numeric ID
            ("12348", "Austria"),       # same customer, two countries:
            ("12348", "Cyprus"),        # both rows kept in Silver, resolved in Gold
        ],
        ["CustomerID", "Country"],
    )

    result = clean_customers(bronze)

    assert dict(result.dtypes) == {"customer_id": "int", "country": "string"}
    assert sorted(tuple(r) for r in result.collect()) == [
        (12346, "United Kingdom"),
        (12347, "Iceland"),
        (12348, "Austria"),
        (12348, "Cyprus"),
    ]


def test_clean_products_normalises_codes_types_price_and_assigns_tier(spark):
    bronze = spark.createDataFrame(
        [
            (" 85123a ", "WHITE HANGING HEART", "2.55"),  # spaces + lower-case code
            ("22423", "damaged", "1.5"),                   # manual note
            ("22424", "?", "0"),                           # no letter at all
            ("22425", "   ", "3"),                         # blank description
            ("22426", None, "4.1"),                        # missing description
        ],
        ["StockCode", "Description", "UnitPrice"],
    )

    result = clean_products(bronze)

    assert dict(result.dtypes) == {
        "stock_code": "string",
        "description": "string",
        "unit_price": "decimal(12,2)",
        "description_tier": "int",
    }
    assert sorted(tuple(r) for r in result.collect()) == [
        ("22423", "damaged", Decimal("1.50"), 2),
        ("22424", "?", Decimal("0.00"), 2),
        ("22425", None, Decimal("3.00"), 3),
        ("22426", None, Decimal("4.10"), 3),
        ("85123A", "WHITE HANGING HEART", Decimal("2.55"), 1),
    ]


def test_clean_orders_dedups_types_recovers_dates_and_sets_line_type(spark):
    bronze = spark.createDataFrame(
        [
            ("536365", "85123a", "6", "12/1/2010 8:26", "17850"),   # lower-case code
            ("536365", "85123a", "6", "12/1/2010 8:26", "17850"),   # exact duplicate
            ("536365", "71053", "6", "12/1/2010 8:90", "17850"),    # invalid date, recoverable
            ("536366", "22633", "-2", "12/1/2010 8:28", None),      # negative without C, no customer
            ("C536379", "D", "-1", "12/1/2010 9:41", "14527"),      # cancellation
            ("A563185", "B", "1", "8/12/2011 14:50", None),         # bad debt
            ("536999", "22111", "1", "99/99/2011 1:00", "12345"),   # invalid date, nothing to recover from
        ],
        ["InvoiceNo", "StockCode", "Quantity", "InvoiceDate", "CustomerID"],
    )

    result = clean_orders(bronze)

    assert dict(result.dtypes) == {
        "invoice_no": "string",
        "stock_code": "string",
        "quantity": "int",
        "invoice_ts": "timestamp",
        "customer_id": "int",
        "line_type": "string",
    }
    assert sorted(result.collect(), key=lambda r: (r.invoice_no, r.stock_code)) == [
        ("536365", "71053", 6, datetime(2010, 12, 1, 8, 26), 17850, "sale"),
        ("536365", "85123A", 6, datetime(2010, 12, 1, 8, 26), 17850, "sale"),
        ("536366", "22633", -2, datetime(2010, 12, 1, 8, 28), None, "adjustment"),
        ("536999", "22111", 1, None, 12345, "sale"),
        ("A563185", "B", 1, datetime(2011, 8, 12, 14, 50), None, "bad_debt"),
        ("C536379", "D", -1, datetime(2010, 12, 1, 9, 41), 14527, "cancellation"),
    ]
