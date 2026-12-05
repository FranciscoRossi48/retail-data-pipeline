"""Shared pytest fixtures."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

import os
import time

import pytest

from pipeline.common import get_spark

# collect() turns Spark timestamps into Python datetimes using the timezone of the Python
# process, not Spark's session timezone. Pin it to UTC too, so tests do not depend on the machine.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark():
    """One Spark session for the whole test run (starting Spark takes a few seconds)."""
    spark = get_spark("tests")
    yield spark
    spark.stop()
