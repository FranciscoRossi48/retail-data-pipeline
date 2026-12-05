"""Tests for the Silver layer."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from decimal import Decimal

from pipeline.silver import clean_customers, clean_products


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
