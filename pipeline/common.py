"""Shared settings for every pipeline step: data locations and the Spark session."""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

import os
from pathlib import Path

from pyspark.sql import SparkSession

# Repository root, resolved from this file's location, so paths work from any working directory.
REPO_ROOT = Path(__file__).resolve().parents[1]

# Base data folder. Can be overridden per environment (dev / test / prod) with an env variable.
DATA_DIR = Path(os.environ.get("RETAIL_DATA_DIR", REPO_ROOT / "data"))

LANDING_DIR = DATA_DIR / "landing"   # source CSV files, as delivered
BRONZE_DIR = DATA_DIR / "lake" / "bronze"
SILVER_DIR = DATA_DIR / "lake" / "silver"
GOLD_DIR = DATA_DIR / "lake" / "gold"


def get_spark(app_name: str = "retail_pipeline") -> SparkSession:
    """Return the Spark session (creates it on the first call, reuses it afterwards).

    No master is set here: run with plain `python`, Spark defaults to local[*];
    run with `spark-submit --master yarn`, the same code runs on a cluster.
    """
    spark = (
        SparkSession.builder.appName(app_name)
        # Interpret and display timestamps in UTC, so results do not depend on the machine's timezone.
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
