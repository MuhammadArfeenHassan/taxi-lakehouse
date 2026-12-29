"""Run the whole pipeline: raw files -> bronze -> silver (+ quarantine) -> gold, logging every check."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from .bronze import RawFile, find_raw_files, load_bronze, load_zones
from .gold import build_gold
from .quality import MAX_QUARANTINE_RATE, DataQualityError, results_frame
from .schema import SERVICES
from .silver import build_silver
from .storage import Storage

TABLES = [
    "dim_zones",
    "bronze_yellow",
    "bronze_green",
    "silver_trips",
    "silver_quarantine",
    "gold_daily_zone_summary",
    "gold_hourly_demand",
    "dq_results",
]


@dataclass
class PipelineResult:
    run_id: str
    landed: dict[str, list[str]]
    checks: list[dict] = field(default_factory=list)
    row_counts: dict[str, int] = field(default_factory=dict)

    def failed(self) -> list[dict]:
        return [c for c in self.checks if c["status"] == "fail"]

    def summary(self) -> str:
        lines = [f"Run {self.run_id}"]
        for service, months in self.landed.items():
            lines.append(f"  landed {service}: {', '.join(months)}")
        lines.append("  rows per table:")
        for t, n in self.row_counts.items():
            lines.append(f"    {t:26s} {n:>12,}")
        lines.append("  checks that didn't pass:")
        flagged = [c for c in self.checks if c["status"] not in ("pass",)]
        if not flagged:
            lines.append("    none")
        for c in sorted(flagged, key=lambda c: (c["status"] != "fail", c.get("service") or "", c.get("source_month") or "")):
            pct = c["failed_rows"] / c["total_rows"] if c["total_rows"] else 0
            where = f"{c.get('service') or ''} {c.get('source_month') or ''}".strip()
            lines.append(
                f"    [{c['status']:>11}] {where:16s} {c['check_name']:28s} "
                f"{c['failed_rows']:>10,} of {c['total_rows']:>10,} ({pct:.2%})"
            )
        return "\n".join(lines)


def run_pipeline(
    spark: SparkSession,
    storage: Storage,
    raw_dir: str,
    months: list[str] | None = None,
    services=SERVICES,
    run_id: str | None = None,
    max_quarantine_rate: float = MAX_QUARANTINE_RATE,
    files: list[RawFile] | None = None,
) -> PipelineResult:
    """Process ``months`` (default: every month found in ``raw_dir``), or exactly ``files``
    when given (that's how the incremental runner passes in what Auto Loader found).

    Safe to rerun: each run replaces the months it processes and leaves the others alone.
    Raises ``DataQualityError`` if a batch gate or reconciliation fails; the failed checks
    are still written to ``dq_results`` first, so you can see why.
    """
    run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]
    if files is None:
        files = find_raw_files(raw_dir, months, services)
    if not files:
        raise FileNotFoundError(f"No TLC files like yellow_tripdata_YYYY-MM.parquet in {raw_dir} for months {months}")

    zones = load_zones(spark, storage, raw_dir)
    landed = load_bronze(spark, storage, files, run_id)

    silver = build_silver(storage, landed, zones, max_quarantine_rate)
    silver_rows = silver.duplicate_rows + silver.rule_rows + silver.gate_rows
    result = PipelineResult(run_id=run_id, landed=landed, checks=list(silver_rows))

    if not silver.passed:
        storage.append(results_frame(spark, silver_rows, run_id, "silver"), "dq_results")
        bad = [f"{c['service']} {c['source_month']}: {c['check_name']} ({c['detail']})" for c in result.failed()]
        raise DataQualityError("Batch gate failed; silver and gold were not changed.\n  " + "\n  ".join(bad))

    gold_rows = build_gold(storage)
    result.checks += gold_rows
    storage.append(results_frame(spark, silver_rows, run_id, "silver"), "dq_results")
    storage.append(results_frame(spark, gold_rows, run_id, "gold"), "dq_results")
    if any(r["status"] == "fail" for r in gold_rows):
        raise DataQualityError("Gold doesn't reconcile with silver:\n  " + "\n  ".join(
            r["detail"] for r in gold_rows if r["status"] == "fail"))

    result.row_counts = {t: storage.read(t).count() for t in TABLES if storage.exists(t)}
    return result

