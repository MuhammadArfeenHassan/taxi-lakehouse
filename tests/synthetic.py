"""Small fake TLC files with known problems planted in them, for tests.

Each service-month file has ``n`` clean trips plus:

* 7 rows that must be quarantined, one per rule: negative fare, dropoff before pickup,
  pickup in 2009, unknown pickup zone, 500-mile trip, 30-hour trip, missing pickup time
* 3 rows that must be kept but flagged: 0 passengers, 'Unknown' zone, total off by $1
* 1 exact duplicate of a clean trip

So every service-month should give ``n + 3`` silver rows and 7 quarantined rows.
The files also drift the way the real ones do: yellow switches from ``Airport_fee`` to
``airport_fee``, ``passenger_count`` changes type, and the second month adds
``cbd_congestion_fee``.
"""

from __future__ import annotations

import os

import numpy as np
import pandas as pd

QUARANTINE_PER_FILE = 7
WARN_PER_FILE = 3
DUPLICATES_PER_FILE = 1
BOROUGHS = ["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "EWR"]


def write_zone_lookup(folder: str) -> None:
    rows = [(i, BOROUGHS[i % len(BOROUGHS)], f"Zone {i}", "Boro Zone") for i in range(1, 264)]
    rows += [(264, "Unknown", "NV", "N/A"), (265, "N/A", "Outside of NYC", "N/A")]
    pd.DataFrame(rows, columns=["LocationID", "Borough", "Zone", "service_zone"]).to_csv(
        os.path.join(folder, "taxi_zone_lookup.csv"), index=False
    )


def _trips(service: str, month: str, n: int, rng, later_layout: bool, bad_fare_share: float = 0.0) -> pd.DataFrame:
    start = pd.Timestamp(f"{month}-01")
    days = (start + pd.offsets.MonthBegin(1) - start).days
    pickup = start + pd.to_timedelta(rng.integers(0, days * 24 * 3600 - 7200, n), unit="s")
    minutes = rng.uniform(3, 60, n)
    dist = np.round(rng.uniform(0.5, 20, n), 2)
    fare = np.round(3 + 2.5 * dist, 2)
    pay = rng.choice([1, 2], n)
    tip = np.where(pay == 1, np.round(fare * 0.2, 2), 0.0)
    df = pd.DataFrame(
        {
            "VendorID": rng.choice([1, 2], n).astype("int32"),
            "pickup": pickup,
            "dropoff": pickup + pd.to_timedelta(minutes, unit="m"),
            "passenger_count": rng.integers(1, 5, n).astype("float64"),
            "trip_distance": dist,
            "RatecodeID": np.ones(n),
            "store_and_fwd_flag": "N",
            "PULocationID": rng.integers(1, 264, n).astype("int32"),
            "DOLocationID": rng.integers(1, 264, n).astype("int32"),
            "payment_type": pay.astype("int64"),
            "fare_amount": fare,
            "extra": 1.0,
            "mta_tax": 0.5,
            "tip_amount": tip,
            "tolls_amount": 0.0,
            "improvement_surcharge": 1.0,
            "congestion_surcharge": 2.5,
        }
    )
    if service == "yellow":
        df["airport_fee"] = 0.0
    else:
        df["ehail_fee"] = np.nan
        df["trip_type"] = 1.0
    if later_layout:
        df["cbd_congestion_fee"] = 0.75
    if bad_fare_share:
        k = int(n * bad_fare_share)
        df.loc[: k - 1, "fare_amount"] = -5.0

    parts = [c for c in ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
                         "congestion_surcharge", "airport_fee", "cbd_congestion_fee", "ehail_fee"] if c in df]
    df["total_amount"] = df[parts].fillna(0).sum(axis=1).round(2)

    def bad(i, **changes):
        row = df.iloc[[i % n]].copy()
        # shift by a few seconds so a planted row is its own trip, not a duplicate of row i
        row["pickup"] = row["pickup"] + pd.Timedelta(seconds=i + 1)
        row["dropoff"] = row["dropoff"] + pd.Timedelta(seconds=i + 1)
        for k, v in changes.items():
            row[k] = v
        return row

    extra_rows = [
        bad(1, fare_amount=-12.0, total_amount=-12.0),                                  # amounts_non_negative
        bad(2, dropoff=df["pickup"].iloc[2] - pd.Timedelta(minutes=5)),                 # dropoff_after_pickup
        bad(3, pickup=pd.Timestamp("2009-01-01 10:00"), dropoff=pd.Timestamp("2009-01-01 10:20")),  # pickup_in_file_month
        bad(4, PULocationID=999),                                                       # pickup_zone_known
        bad(5, trip_distance=500.0),                                                    # distance_valid
        bad(6, dropoff=df["pickup"].iloc[6] + pd.Timedelta(hours=30)),                  # duration_under_24h
        bad(7, pickup=pd.NaT),                                                          # pickup_present
        bad(8, passenger_count=0.0),                                                    # warn: passenger count
        bad(9, PULocationID=264),                                                       # warn: unknown zone
        bad(10, total_amount=df["total_amount"].iloc[10 % n] + 1.0),                     # warn: total doesn't add up
        df.iloc[[0]].copy(),                                                            # exact duplicate
    ]
    out = pd.concat([df, *extra_rows], ignore_index=True)

    prefix = "tpep" if service == "yellow" else "lpep"
    out = out.rename(columns={"pickup": f"{prefix}_pickup_datetime", "dropoff": f"{prefix}_dropoff_datetime"})
    if service == "yellow" and not later_layout:
        out = out.rename(columns={"airport_fee": "Airport_fee"})   # older files capitalize it
    if later_layout:
        out["passenger_count"] = out["passenger_count"].astype("Int64")  # type drift
    for c in out.columns:
        if c.endswith("_datetime"):
            out[c] = out[c].astype("datetime64[us]")
    return out


def make_raw(folder: str, months=("2024-01", "2024-02"), n: int = 200, seed: int = 0, services=("yellow", "green"),
             bad_fare_share: float = 0.0) -> str:
    """Write fake raw files into ``folder``. The first month uses the older file layout."""
    os.makedirs(folder, exist_ok=True)
    write_zone_lookup(folder)
    rng = np.random.default_rng(seed)
    for i, month in enumerate(months):
        for service in services:
            df = _trips(service, month, n, rng, later_layout=i > 0, bad_fare_share=bad_fare_share)
            df.to_parquet(os.path.join(folder, f"{service}_tripdata_{month}.parquet"), index=False)
    return folder
