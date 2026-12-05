"""Tests for the Silver layer."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pipeline.silver import clean_customers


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
