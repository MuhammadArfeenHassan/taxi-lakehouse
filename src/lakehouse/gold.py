"""Gold: tables people (and models) actually use, rebuilt from silver on every run.

* ``gold_daily_zone_summary``: trips, revenue, fares, duration, speed and card tip rate
  per service, day and pickup zone. The table behind a dashboard.
* ``gold_hourly_demand``: trips per service, pickup zone, day and hour. A clean time
  series, ready for a demand-forecasting model.

Rebuilding gold in full keeps it simple and always consistent with silver. At a few
months of data that's cheap; at years of data you'd switch to replacing only the
changed months, the same way silver does.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .storage import Storage


def daily_zone_summary(trips: DataFrame) -> DataFrame:
    card = F.col("payment_type") == 1
    return (
        trips.groupBy("service", "pickup_date", "pickup_borough", "pickup_zone")
        .agg(
            F.count(F.lit(1)).alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
            F.round(F.sum("trip_distance_mi") / (F.sum("trip_minutes") / 60.0), 2).alias("avg_speed_mph"),
            F.round(
                F.sum(F.when(card, F.col("tip_amount"))) / F.sum(F.when(card, F.col("fare_amount"))), 4
            ).alias("card_tip_rate"),
        )
    )


def hourly_demand(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy(
            "service",
            "pickup_zone_id",
            "pickup_borough",
            "pickup_zone",
            "pickup_date",
            F.hour("pickup_ts").alias("pickup_hour"),
        )
        .agg(F.count(F.lit(1)).alias("trips"), F.round(F.avg("trip_minutes"), 2).alias("avg_trip_minutes"))
        .withColumn("day_of_week", F.date_format("pickup_date", "E"))
    )


def build_gold(storage: Storage) -> list[dict]:
    """Rebuild gold from silver and check it adds up. Returns reconciliation check rows."""
    trips = storage.read("silver_trips")
    storage.overwrite(daily_zone_summary(trips), "gold_daily_zone_summary")
    storage.overwrite(hourly_demand(trips), "gold_hourly_demand")

    silver_tot = {
        r["service"]: (r["n"], r["rev"])
        for r in trips.groupBy("service").agg(F.count(F.lit(1)).alias("n"), F.sum("total_amount").alias("rev")).collect()
    }
    daily = storage.read("gold_daily_zone_summary")
    hourly = storage.read("gold_hourly_demand")
    daily_tot = {r["service"]: (r["n"], r["rev"]) for r in daily.groupBy("service").agg(
        F.sum("trips").alias("n"), F.sum("revenue").alias("rev")).collect()}
    hourly_tot = {r["service"]: r["n"] for r in hourly.groupBy("service").agg(F.sum("trips").alias("n")).collect()}

    rows = []
    for service, (n, rev) in sorted(silver_tot.items()):
        dn, drev = daily_tot.get(service, (0, 0.0))
        hn = hourly_tot.get(service, 0)
        trips_ok = n == dn == hn
        # revenue is rounded per gold row, so allow a cent per row
        rev_ok = abs((rev or 0) - (drev or 0)) <= 0.01 * max(1, daily.filter(F.col("service") == service).count())
        rows.append(dict(
            service=service, source_month=None, check_name="gold_trips_match_silver", severity="fail",
            status="pass" if trips_ok else "fail", failed_rows=abs(n - dn) + abs(n - hn), total_rows=n,
            detail=f"silver {n} trips, daily summary {dn}, hourly demand {hn}",
        ))
        rows.append(dict(
            service=service, source_month=None, check_name="gold_revenue_matches_silver", severity="fail",
            status="pass" if rev_ok else "fail", failed_rows=0 if rev_ok else 1, total_rows=n,
            detail=f"silver ${rev or 0:,.2f}, daily summary ${drev or 0:,.2f}",
        ))
    return rows
