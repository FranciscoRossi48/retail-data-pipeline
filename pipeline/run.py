"""Run the whole pipeline in order: Bronze -> Silver -> Gold -> data quality checks.

From the repository root:
    python -m pipeline.run                           # snapshot date = today
    python -m pipeline.run --snapshot-date 2026-12-07  # re-run (backfill) a given day
"""
# AI-assisted: drafted with Claude (Anthropic), reviewed and validated by the author.

import argparse
import time
from datetime import date

from pipeline.bronze import load_bronze
from pipeline.common import get_spark
from pipeline.gold import load_gold
from pipeline.quality import run_quality_checks
from pipeline.silver import load_silver


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the retail data pipeline.")
    parser.add_argument(
        "--snapshot-date",
        type=date.fromisoformat,
        default=date.today(),
        help="Date of the price snapshot, YYYY-MM-DD (default: today).",
    )
    args = parser.parse_args()

    spark = get_spark("retail_pipeline")
    steps = [
        ("bronze", lambda: load_bronze(spark)),
        ("silver", lambda: load_silver(spark)),
        ("gold", lambda: load_gold(spark, args.snapshot_date)),
        ("quality", lambda: run_quality_checks(spark)),
    ]
    try:
        for name, step in steps:
            start = time.time()
            print(f"== {name}")
            step()
            print(f"== {name} done in {time.time() - start:.1f}s")
    finally:
        # Always release Spark, also when a step fails. The exception still propagates,
        # so the process exits with an error code and a scheduler sees the failure.
        spark.stop()


if __name__ == "__main__":
    main()
