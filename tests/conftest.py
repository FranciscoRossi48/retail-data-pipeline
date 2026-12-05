"""Shared pytest fixtures."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

import pytest

from pipeline.common import get_spark


@pytest.fixture(scope="session")
def spark():
    """One Spark session for the whole test run (starting Spark takes a few seconds)."""
    spark = get_spark("tests")
    yield spark
    spark.stop()
