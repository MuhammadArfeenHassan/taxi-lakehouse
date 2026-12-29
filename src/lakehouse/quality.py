"""Data-quality rules, the quarantine, and the batch gate.

Three kinds of checks:

* **Row rules** run on every silver row. A ``quarantine`` rule sends a failing row to
  ``silver_quarantine`` with the names of every rule it broke, so nothing is silently
  dropped and every bad row can be explained. A ``warn`` rule keeps the row but counts it.
* **Batch gates** run on each service-month before anything is written to silver. If a
  batch looks broken (empty, or too many rows quarantined, which usually means the source
  file changed), the run stops and silver and gold keep their last good version.
* **Reconciliation** checks that gold adds up to silver.

Every check writes one row per service-month to ``dq_results`` on every run, pass or fail,
so data quality can be tracked over time.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


class DataQualityError(RuntimeError):
    """A batch gate failed; nothing was written to silver or gold."""


@dataclass(frozen=True)
class Rule:
    name: str
    severity: str  # "quarantine" or "warn"
    passes_when: str  # Spark SQL; NULL counts as a failure
    description: str


# total_amount minus the sum of its parts (positive: the total has money no column explains).
_GAP = (
    "(total_amount - (fare_amount + coalesce(extra,0) + coalesce(mta_tax,0) + coalesce(tip_amount,0) "
    "+ coalesce(tolls_amount,0) + coalesce(improvement_surcharge,0) + coalesce(congestion_surcharge,0) "
    "+ coalesce(airport_fee,0) + coalesce(cbd_congestion_fee,0) + coalesce(ehail_fee,0)))"
)
# Fees that some meters (vendor 1 in 2026 data) also include in extra, so they're counted twice.
_FEES_IN_EXTRA = "(coalesce(congestion_surcharge,0) + coalesce(cbd_congestion_fee,0) + coalesce(airport_fee,0))"
# extra is 0 but the total holds exactly the overnight ($1) or rush-hour ($2.50) surcharge.
_EXTRA_NOT_ITEMIZED = (
    f"(coalesce(extra,0) = 0 AND coalesce(abs({_GAP} - 1) <= 0.05 OR abs({_GAP} - 2.5) <= 0.05, false))"
)


ROW_RULES = [
    Rule("pickup_present", "quarantine", "pickup_ts IS NOT NULL AND dropoff_ts IS NOT NULL",
         "Pickup and dropoff times are recorded"),
    Rule("dropoff_after_pickup", "quarantine", "dropoff_ts > pickup_ts",
         "The trip ends after it starts"),
    Rule("duration_under_24h", "quarantine", "dropoff_ts < pickup_ts + INTERVAL 24 HOURS",
         "No trip lasts a day or more"),
    Rule("pickup_in_file_month", "quarantine",
         "pickup_ts >= to_timestamp(source_month || '-01') - INTERVAL 1 DAY AND "
         "pickup_ts < add_months(to_timestamp(source_month || '-01'), 1) + INTERVAL 1 DAY",
         "Pickup falls in the month the file is for (1 day of slack at each end)"),
    Rule("distance_valid", "quarantine", "trip_distance_mi >= 0 AND trip_distance_mi < 200",
         "Distance between 0 and 200 miles"),
    Rule("amounts_non_negative", "quarantine", "fare_amount >= 0 AND total_amount >= 0",
         "No negative fares or totals (reversals and voids)"),
    Rule("pickup_zone_known", "quarantine", "pickup_borough IS NOT NULL",
         "Pickup zone exists in the zone lookup"),
    Rule("dropoff_zone_known", "quarantine", "dropoff_borough IS NOT NULL",
         "Dropoff zone exists in the zone lookup"),
    Rule("passenger_count_plausible", "warn", "passenger_count IS NULL OR passenger_count BETWEEN 1 AND 8",
         "Driver-entered passenger count is 1-8 (often 0 in practice)"),
    Rule("zone_identified", "warn", "pickup_borough NOT IN ('Unknown', 'N/A') AND dropoff_borough NOT IN ('Unknown', 'N/A')",
         "Pickup and dropoff are real NYC zones, not 'Unknown' or outside NYC"),
    Rule("total_adds_up", "warn",
         f"coalesce(abs({_GAP}) <= 0.05, false) "
         f"OR coalesce(abs({_GAP} + {_FEES_IN_EXTRA}) <= 0.05, false) "
         f"OR {_EXTRA_NOT_ITEMIZED}",
         "Total equals the sum of its parts within 5 cents. Two vendor habits also pass: congestion, "
         "CBD and airport fees repeated inside extra (vendor 1), and a rush-hour or overnight "
         "surcharge left out of extra, which extra_itemized counts on its own"),
    Rule("extra_itemized", "warn", f"NOT {_EXTRA_NOT_ITEMIZED}",
         "The $1 overnight or $2.50 rush-hour surcharge is in extra, not only in the total"),
    Rule("payment_type_known", "warn", "payment_type BETWEEN 0 AND 6",
         "Payment type is a documented code"),
]

# A service-month with more than this share of rows quarantined stops the run.
MAX_QUARANTINE_RATE = 0.20

DQ_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("run_ts", T.TimestampType()),
        T.StructField("layer", T.StringType()),
        T.StructField("service", T.StringType()),
        T.StructField("source_month", T.StringType()),
        T.StructField("check_name", T.StringType()),
        T.StructField("severity", T.StringType()),
        T.StructField("status", T.StringType()),  # pass / warn / quarantined / fail
        T.StructField("failed_rows", T.LongType()),
        T.StructField("total_rows", T.LongType()),
        T.StructField("failed_pct", T.DoubleType()),
        T.StructField("detail", T.StringType()),
    ]
)


def apply_row_rules(df: DataFrame, rules=ROW_RULES) -> DataFrame:
    """Add ``_failed_rules`` (names of every rule the row breaks) and ``_quarantined``."""
    checks = [
        F.when(~F.coalesce(F.expr(f"({r.passes_when})"), F.lit(False)), F.lit(r.name)) for r in rules
    ]
    quarantine_names = [r.name for r in rules if r.severity == "quarantine"]
    failed = F.filter(F.array(*checks), lambda x: x.isNotNull())
    out = df.withColumn("_failed_rules", failed)
    return out.withColumn(
        "_quarantined",
        F.exists(F.col("_failed_rules"), lambda x: x.isin(*quarantine_names)),
    )


def summarize_rules(checked: DataFrame, rules=ROW_RULES) -> list[dict]:
    """One pass over the data: per service-month, how many rows broke each rule."""
    aggs = [F.count(F.lit(1)).alias("_total"), F.sum(F.col("_quarantined").cast("long")).alias("_quarantined_n")]
    aggs += [F.sum(F.array_contains("_failed_rules", r.name).cast("long")).alias(r.name) for r in rules]
    rows = checked.groupBy("service", "source_month").agg(*aggs).collect()
    out = []
    for row in rows:
        total = row["_total"]
        for r in rules:
            n = row[r.name] or 0
            out.append(
                dict(
                    service=row["service"], source_month=row["source_month"], check_name=r.name, severity=r.severity,
                    status="pass" if n == 0 else ("quarantined" if r.severity == "quarantine" else "warn"),
                    failed_rows=n, total_rows=total, detail=r.description,
                )
            )
        out.append(
            dict(
                service=row["service"], source_month=row["source_month"], check_name="_quarantined_rows",
                severity="info", status="pass", failed_rows=row["_quarantined_n"] or 0, total_rows=total,
                detail="Rows sent to silver_quarantine (broke at least one quarantine rule)",
            )
        )
    return out


def batch_gates(rule_rows: list[dict], expected: list[tuple[str, str]], max_quarantine_rate=MAX_QUARANTINE_RATE) -> list[dict]:
    """Checks on each whole service-month. Any 'fail' here stops the run."""
    totals = {(r["service"], r["source_month"]): r for r in rule_rows if r["check_name"] == "_quarantined_rows"}
    gates = []
    for service, month in expected:
        t = totals.get((service, month))
        total = t["total_rows"] if t else 0
        gates.append(
            dict(
                service=service, source_month=month, check_name="batch_not_empty", severity="fail",
                status="pass" if total > 0 else "fail", failed_rows=0, total_rows=total,
                detail="The month's file produced at least one row",
            )
        )
        q = t["failed_rows"] if t else 0
        rate = q / total if total else 0.0
        gates.append(
            dict(
                service=service, source_month=month, check_name="quarantine_rate", severity="fail",
                status="pass" if rate <= max_quarantine_rate else "fail", failed_rows=q, total_rows=total,
                detail=f"At most {max_quarantine_rate:.0%} of rows quarantined; more usually means the source changed",
            )
        )
    return gates


def results_frame(spark: SparkSession, rows: list[dict], run_id: str, layer: str) -> DataFrame:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    records = []
    for r in rows:
        total = int(r.get("total_rows") or 0)
        failed = int(r.get("failed_rows") or 0)
        records.append(
            (run_id, now, layer, r.get("service"), r.get("source_month"), r["check_name"], r["severity"],
             r["status"], failed, total, (failed / total) if total else 0.0, r.get("detail"))
        )
    return spark.createDataFrame(records, DQ_SCHEMA)
