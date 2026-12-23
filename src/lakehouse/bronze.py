"""Bronze: land the raw monthly files as they are, plus where each row came from.

One table per service (``bronze_yellow``, ``bronze_green``) because the two have
different raw columns. Each month is its own partition, so re-landing a month
replaces it instead of duplicating it. The only changes to the raw data are
lowercased column names and stable types for known columns, so months with
different TLC file layouts can sit in one table.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schema import RAW_TYPES, SERVICES
from .storage import Storage

FILE_RE = re.compile(r"^(yellow|green)_tripdata_(\d{4}-\d{2})\.parquet$")


@dataclass
class RawFile:
    service: str
    month: str
    path: str


def find_raw_files(raw_dir: str, months: list[str] | None = None, services=SERVICES) -> list[RawFile]:
    """TLC monthly files in ``raw_dir`` (e.g. ``yellow_tripdata_2024-01.parquet``)."""
    found = []
    for name in sorted(os.listdir(raw_dir)):
        m = FILE_RE.match(name)
        if m and m.group(1) in services and (months is None or m.group(2) in months):
            found.append(RawFile(service=m.group(1), month=m.group(2), path=os.path.join(raw_dir, name)))
    return found


def standardize_raw(df: DataFrame) -> DataFrame:
    """Lowercase column names and cast known columns to stable types."""
    lowered = {c: c.lower() for c in df.columns}
    if len(set(lowered.values())) != len(lowered):
        raise ValueError(f"columns clash after lowercasing: {df.columns}")
    out = df.select([F.col(f"`{c}`").alias(lc) for c, lc in lowered.items()])
    return out.select(
        [F.col(c).cast(RAW_TYPES[c]).alias(c) if c in RAW_TYPES else F.col(c) for c in out.columns]
    )


def read_raw_file(spark: SparkSession, f: RawFile, run_id: str) -> DataFrame:
    df = standardize_raw(spark.read.parquet(f.path))
    return df.select(
        "*",
        F.lit(f.service).alias("_service"),
        F.lit(f.month).alias("_source_month"),
        F.lit(os.path.basename(f.path)).alias("_source_file"),
        F.lit(run_id).alias("_run_id"),
        F.current_timestamp().alias("_ingested_at"),
    )


def load_bronze(spark: SparkSession, storage: Storage, files: list[RawFile], run_id: str) -> dict[str, list[str]]:
    """Land ``files`` into bronze. Returns {service: [months landed]}."""
    landed: dict[str, list[str]] = {}
    for service in SERVICES:
        mine = [f for f in files if f.service == service]
        if not mine:
            continue
        frames = [read_raw_file(spark, f, run_id) for f in mine]
        df = frames[0]
        for other in frames[1:]:
            df = df.unionByName(other, allowMissingColumns=True)
        months = sorted({f.month for f in mine})
        storage.replace_partitions(df, f"bronze_{service}", "_source_month", months)
        landed[service] = months
    return landed


def load_zones(spark: SparkSession, storage: Storage, raw_dir: str) -> DataFrame:
    """The taxi zone lookup (LocationID -> borough, zone). Small, so it's simply replaced each run."""
    path = os.path.join(raw_dir, "taxi_zone_lookup.csv")
    df = spark.read.option("header", True).csv(path)
    cols = {c.lower(): c for c in df.columns}
    zones = df.select(
        F.col(cols["locationid"]).cast("int").alias("zone_id"),
        F.col(cols["borough"]).alias("borough"),
        F.col(cols["zone"]).alias("zone"),
        F.col(cols["service_zone"]).alias("service_zone"),
    )
    storage.overwrite(zones, "dim_zones")
    return storage.read("dim_zones")
