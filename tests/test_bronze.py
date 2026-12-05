"""Tests for the Bronze layer."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

from pipeline.bronze import add_ingestion_metadata


def test_add_ingestion_metadata_keeps_source_data_and_adds_audit_columns(spark):
    raw = spark.createDataFrame(
        [("12346", "United Kingdom"), (None, "France")],
        ["CustomerID", "Country"],
    )

    result = add_ingestion_metadata(raw, "customers.csv")

    # Source columns and values are untouched (including the null).
    assert result.select("CustomerID", "Country").collect() == raw.collect()
    # Two audit columns are added at the end.
    assert result.columns == ["CustomerID", "Country", "_source_file", "_ingested_at"]
    rows = result.collect()
    assert all(r["_source_file"] == "customers.csv" for r in rows)
    assert all(r["_ingested_at"] is not None for r in rows)
