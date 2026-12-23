"""Silver: one clean, typed, deduplicated trips table for both services.

Steps for the months being processed:

1. Map yellow and green bronze rows onto one schema (``SILVER_COLUMNS``).
2. Add zone names, trip duration and a ``trip_id``.
3. Remove exact duplicate records.
4. Run the row rules; rows that break a quarantine rule go to ``silver_quarantine``.
5. Run the batch gates. Only if they pass are ``silver_trips`` and ``silver_quarantine``
   updated, month by month.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .quality import MAX_QUARANTINE_RATE, apply_row_rules, batch_gates, summarize_rules
from .schema import SILVER_COLUMNS, TRIP_KEY
from .storage import Storage


def to_silver_schema(bronze: DataFrame, service: str) -> DataFrame:
    idx = 1 if service == "yellow" else 2
    cols = []
    for name, spec in SILVER_COLUMNS.items():
        typ, src = spec[0], spec[idx]
        if src is not None and src in bronze.columns:
            cols.append(F.col(src).cast(typ).alias(name))
        else:
            cols.append(F.lit(None).cast(typ).alias(name))
    meta = [
        F.lit(service).alias("service"),
        F.col("_source_month").alias("source_month"),
        F.col("_source_file").alias("source_file"),
        F.col("_ingested_at").alias("ingested_at"),
    ]
    return bronze.select(*meta, *cols)


def enrich(trips: DataFrame, zones: DataFrame) -> DataFrame:
    pz = zones.select(
        F.col("zone_id").alias("pickup_zone_id"), F.col("borough").alias("pickup_borough"), F.col("zone").alias("pickup_zone")
    )
    dz = zones.select(
        F.col("zone_id").alias("dropoff_zone_id"), F.col("borough").alias("dropoff_borough"), F.col("zone").alias("dropoff_zone")
    )
    out = trips.join(F.broadcast(pz), "pickup_zone_id", "left").join(F.broadcast(dz), "dropoff_zone_id", "left")
    key = F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRIP_KEY])
    out = out.select(
        F.sha2(key, 256).alias("trip_id"),
        "*",
        ((F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0).alias("trip_minutes"),
        F.to_date("pickup_ts").alias("pickup_date"),
    )
    first = ["trip_id", "service", "source_month", "pickup_ts", "dropoff_ts", "pickup_date", "trip_minutes",
             "pickup_zone_id", "pickup_borough", "pickup_zone", "dropoff_zone_id", "dropoff_borough", "dropoff_zone"]
    return out.select(*first, *[c for c in out.columns if c not in first])


@dataclass
class SilverResult:
    rule_rows: list[dict]
    gate_rows: list[dict]
    duplicate_rows: list[dict]
    passed: bool


def build_silver(
    storage: Storage,
    landed: dict[str, list[str]],
    zones: DataFrame,
    max_quarantine_rate: float = MAX_QUARANTINE_RATE,
    write: bool = True,
) -> SilverResult:
    parts = []
    for service, months in landed.items():
        b = storage.read(f"bronze_{service}").filter(F.col("_source_month").isin(months))
        parts.append(to_silver_schema(b, service))
    if not parts:
        return SilverResult([], [], [], True)
    trips = parts[0]
    for p in parts[1:]:
        trips = trips.unionByName(p)
    trips = enrich(trips, zones)

    # Exact duplicate records: keep one, count the rest.
    before = trips.groupBy("service", "source_month").count().withColumnRenamed("count", "n_before")
    deduped = trips.dropDuplicates(["trip_id"])
    after = deduped.groupBy("service", "source_month").count().withColumnRenamed("count", "n_after")
    dup_rows = [
        dict(service=r["service"], source_month=r["source_month"], check_name="duplicates_removed", severity="info",
             status="pass" if r["n_before"] == r["n_after"] else "warn", failed_rows=r["n_before"] - r["n_after"],
             total_rows=r["n_before"], detail="Exact duplicate trip records removed")
        for r in before.join(after, ["service", "source_month"]).collect()
    ]

    checked = _try_cache(apply_row_rules(deduped))
    rule_rows = summarize_rules(checked)
    expected = [(s, m) for s, months in landed.items() for m in months]
    gate_rows = batch_gates(rule_rows, expected, max_quarantine_rate)
    passed = all(g["status"] != "fail" for g in gate_rows)

    if passed and write:
        # Kept rows carry the warn rules they broke; quarantined rows carry every rule they broke.
        clean = checked.filter(~F.col("_quarantined")).drop("_quarantined").withColumnRenamed("_failed_rules", "dq_warnings")
        bad = checked.filter(F.col("_quarantined")).drop("_quarantined").withColumnRenamed("_failed_rules", "dq_failed_rules")
        # Partitioned by "<service>_<month>" so each service-month is replaced on its own.
        storage.replace_partitions(
            _with_batch(clean), "silver_trips", "batch", [f"{s}_{m}" for s, m in expected]
        )
        storage.replace_partitions(
            _with_batch(bad), "silver_quarantine", "batch", [f"{s}_{m}" for s, m in expected]
        )
    _try_unpersist(checked)
    return SilverResult(rule_rows, gate_rows, dup_rows, passed)


def _try_cache(df: DataFrame) -> DataFrame:
    """Caching saves recomputing the checks for each write. Some Databricks serverless
    environments don't allow it, and the pipeline works without it, just slower."""
    try:
        return df.cache()
    except Exception:  # noqa: BLE001
        return df


def _try_unpersist(df: DataFrame) -> None:
    try:
        df.unpersist()
    except Exception:  # noqa: BLE001
        pass


def _with_batch(df: DataFrame) -> DataFrame:
    return df.withColumn("batch", F.concat_ws("_", "service", "source_month"))
