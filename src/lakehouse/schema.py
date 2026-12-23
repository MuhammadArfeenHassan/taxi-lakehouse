"""The two raw sources and the one schema they're unified into.

Yellow and green cabs report the same kind of trip with different column names
(``tpep_pickup_datetime`` vs ``lpep_pickup_datetime``), a few columns only one of them
has (``airport_fee``, ``trip_type``, ``ehail_fee``), and the TLC changes the files over
time: ``Airport_fee`` vs ``airport_fee``, ``passenger_count`` as double in some years and
integer in others, and ``cbd_congestion_fee`` added in 2025. Bronze lowercases names and
casts known columns to stable types; silver maps both services onto ``SILVER_COLUMNS``.
"""

from __future__ import annotations

SERVICES = ("yellow", "green")

# Stable raw types (after lowercasing column names). Unknown new columns pass through as-is.
RAW_TYPES = {
    "vendorid": "bigint",
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "lpep_pickup_datetime": "timestamp",
    "lpep_dropoff_datetime": "timestamp",
    "passenger_count": "double",
    "trip_distance": "double",
    "ratecodeid": "double",
    "store_and_fwd_flag": "string",
    "pulocationid": "bigint",
    "dolocationid": "bigint",
    "payment_type": "bigint",
    "fare_amount": "double",
    "extra": "double",
    "mta_tax": "double",
    "tip_amount": "double",
    "tolls_amount": "double",
    "ehail_fee": "double",
    "improvement_surcharge": "double",
    "total_amount": "double",
    "trip_type": "double",
    "congestion_surcharge": "double",
    "airport_fee": "double",
    "cbd_congestion_fee": "double",
}

# silver column -> (type, yellow source column, green source column). None = not reported.
SILVER_COLUMNS = {
    "vendor_id": ("bigint", "vendorid", "vendorid"),
    "pickup_ts": ("timestamp", "tpep_pickup_datetime", "lpep_pickup_datetime"),
    "dropoff_ts": ("timestamp", "tpep_dropoff_datetime", "lpep_dropoff_datetime"),
    "passenger_count": ("int", "passenger_count", "passenger_count"),
    "trip_distance_mi": ("double", "trip_distance", "trip_distance"),
    "rate_code_id": ("int", "ratecodeid", "ratecodeid"),
    "store_and_fwd_flag": ("string", "store_and_fwd_flag", "store_and_fwd_flag"),
    "pickup_zone_id": ("int", "pulocationid", "pulocationid"),
    "dropoff_zone_id": ("int", "dolocationid", "dolocationid"),
    "payment_type": ("int", "payment_type", "payment_type"),
    "fare_amount": ("double", "fare_amount", "fare_amount"),
    "extra": ("double", "extra", "extra"),
    "mta_tax": ("double", "mta_tax", "mta_tax"),
    "tip_amount": ("double", "tip_amount", "tip_amount"),
    "tolls_amount": ("double", "tolls_amount", "tolls_amount"),
    "improvement_surcharge": ("double", "improvement_surcharge", "improvement_surcharge"),
    "congestion_surcharge": ("double", "congestion_surcharge", "congestion_surcharge"),
    "airport_fee": ("double", "airport_fee", None),
    "cbd_congestion_fee": ("double", "cbd_congestion_fee", "cbd_congestion_fee"),
    "ehail_fee": ("double", None, "ehail_fee"),
    "total_amount": ("double", "total_amount", "total_amount"),
    "trip_type": ("int", None, "trip_type"),
}

# Columns that make a trip unique enough to spot exact duplicate records.
TRIP_KEY = [
    "service",
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pickup_zone_id",
    "dropoff_zone_id",
    "trip_distance_mi",
    "total_amount",
]

PAYMENT_TYPES = {0: "Flex fare", 1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute", 5: "Unknown", 6: "Voided"}
