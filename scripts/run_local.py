"""Run the pipeline on your own machine.

    python scripts/run_local.py                                # every month in data/raw, Delta tables
    python scripts/run_local.py --months 2024-02               # reprocess just February
    python scripts/run_local.py --format parquet               # no Delta jars needed
    python scripts/run_local.py --incremental                  # only files that are new since the last run

Needs Java 17+. On Windows, run it in WSL (Spark needs extra Hadoop files to write on
native Windows), or use the Databricks notebook instead.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lakehouse import DataQualityError, Storage, run_pipeline  # noqa: E402
from lakehouse.incremental import run_incremental  # noqa: E402
from lakehouse.spark import get_spark  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--raw", default=str(ROOT / "data" / "raw"))
    p.add_argument("--lake", default=str(ROOT / "data" / "lake"))
    p.add_argument("--months", nargs="+", default=None, help="YYYY-MM; default: every month in --raw")
    p.add_argument("--format", choices=["delta", "parquet"], default="delta")
    p.add_argument("--max-quarantine-rate", type=float, default=0.20)
    p.add_argument("--incremental", action="store_true",
                   help="process only new files (a directory listing stands in for Auto Loader locally)")
    p.add_argument("--allow-overwrites", action="store_true", help="with --incremental: reprocess changed files")
    args = p.parse_args()

    spark = get_spark(args.format)
    storage = Storage(spark, args.lake, mode="path", table_format=args.format)
    try:
        if args.incremental:
            result = run_incremental(spark, storage, args.raw, allow_overwrites=args.allow_overwrites,
                                     max_quarantine_rate=args.max_quarantine_rate)
            if result is None:
                print("No new files since the last run. Nothing to do.")
                return 0
        else:
            result = run_pipeline(spark, storage, args.raw, args.months, max_quarantine_rate=args.max_quarantine_rate)
    except DataQualityError as exc:
        print(f"\nSTOPPED: {exc}\nSee the dq_results table for details.")
        return 2
    print(result.summary())

    print("\nBusiest pickup zones:")
    (
        storage.read("gold_daily_zone_summary")
        .groupBy("service", "pickup_zone")
        .sum("trips")
        .withColumnRenamed("sum(trips)", "trips")
        .orderBy("trips", ascending=False)
        .show(10, truncate=False)
    )
    print("Why rows were quarantined:")
    storage.read("silver_quarantine").selectExpr("explode(dq_failed_rules) AS rule").groupBy("rule").count() \
        .orderBy("count", ascending=False).show(truncate=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
