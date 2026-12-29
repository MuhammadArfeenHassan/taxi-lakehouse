"""Incremental runs: process only files that are new since the last successful run.

Two steps, kept apart on purpose:

1. **Discover.** On Databricks, Auto Loader watches the raw volume. It reads only the file
   listing (``binaryFile`` format, file contents never selected) and appends each new
   file to ``ops_file_manifest``. Its checkpoint guarantees every file is recorded exactly
   once, even if a run crashes halfway. Locally (and in tests) a plain directory listing
   fills the same manifest.
2. **Process.** Files in the manifest that aren't in ``ops_ingest_log`` yet go through the
   normal pipeline. Only after the pipeline succeeds are they written to the ingest log.
   If a quality gate stops the run, the files stay pending and are retried next time.

Why not process inside Auto Loader's stream with ``foreachBatch``? On serverless compute
that code runs in a separate process that can't import this repo, and the pipeline's
month-level gates and reconciliation want a whole batch, not a stream. Discovery as a
stream plus processing as a batch keeps both simple.

A file that is re-uploaded with the same name (the TLC sometimes republishes a month
with corrections) is picked up again only with ``allow_overwrites=True``. That's safe
here because each month is replaced as a whole, never appended twice.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .bronze import FILE_RE, RawFile
from .pipeline import PipelineResult, run_pipeline
from .quality import MAX_QUARANTINE_RATE
from .storage import Storage

MANIFEST = "ops_file_manifest"
INGEST_LOG = "ops_ingest_log"
TRIP_FILE_GLOB = "*_tripdata_*.parquet"

MANIFEST_SCHEMA = T.StructType(
    [
        T.StructField("path", T.StringType()),
        T.StructField("file_name", T.StringType()),
        T.StructField("modification_time", T.TimestampType()),
        T.StructField("size_bytes", T.LongType()),
        T.StructField("discovered_at", T.TimestampType()),
    ]
)
LOG_SCHEMA = T.StructType(
    [
        T.StructField("path", T.StringType()),
        T.StructField("modification_time", T.TimestampType()),
        T.StructField("run_id", T.StringType()),
        T.StructField("processed_at", T.TimestampType()),
    ]
)


# -- 1. discover -----------------------------------------------------------------------

def discover_with_autoloader(
    spark: SparkSession, storage: Storage, raw_dir: str, checkpoint_dir: str, allow_overwrites: bool = False
) -> None:
    """Databricks only: record new trip files in the manifest with Auto Loader, then stop."""
    if storage.mode != "catalog":
        raise ValueError("Auto Loader discovery writes to a Unity Catalog table; use mode='catalog'")
    listing = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", TRIP_FILE_GLOB)
        .option("cloudFiles.allowOverwrites", str(allow_overwrites).lower())
        .load(raw_dir)
        # never select `content`, so file bodies aren't read here
        .select(
            F.col("path"),
            F.element_at(F.split(F.col("path"), "/"), -1).alias("file_name"),
            F.col("modificationTime").alias("modification_time"),
            F.col("length").alias("size_bytes"),
            F.current_timestamp().alias("discovered_at"),
        )
    )
    query = (
        listing.writeStream.option("checkpointLocation", checkpoint_dir)
        .trigger(availableNow=True)
        .toTable(storage.ref(MANIFEST))
    )
    query.awaitTermination()


def discover_by_listing(spark: SparkSession, storage: Storage, raw_dir: str, allow_overwrites: bool = False) -> None:
    """Local stand-in for Auto Loader: same manifest, filled from a directory listing."""
    seen: dict[str, set] = {}
    if storage.exists(MANIFEST):
        for r in storage.read(MANIFEST).select("path", "modification_time").collect():
            seen.setdefault(r["path"], set()).add(r["modification_time"])
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for name in sorted(os.listdir(raw_dir)):
        if not FILE_RE.match(name):
            continue
        path = os.path.join(raw_dir, name)
        st = os.stat(path)
        mtime = datetime.fromtimestamp(st.st_mtime, timezone.utc).replace(tzinfo=None)
        if path in seen and (not allow_overwrites or mtime in seen[path]):
            continue
        rows.append((path, name, mtime, int(st.st_size), now))
    if rows:
        storage.append(spark.createDataFrame(rows, MANIFEST_SCHEMA), MANIFEST)


# -- 2. process ------------------------------------------------------------------------

def pending_files(storage: Storage) -> list[tuple[RawFile, object]]:
    """Files in the manifest whose latest version hasn't been processed yet."""
    if not storage.exists(MANIFEST):
        return []
    manifest = storage.read(MANIFEST)
    latest = manifest.groupBy("path", "file_name").agg(F.max("modification_time").alias("modification_time"))
    if storage.exists(INGEST_LOG):
        done = storage.read(INGEST_LOG).select("path", "modification_time")
        latest = latest.join(done, ["path", "modification_time"], "left_anti")
    out = []
    for r in latest.orderBy("file_name").collect():
        m = FILE_RE.match(r["file_name"])
        if m:
            out.append((RawFile(service=m.group(1), month=m.group(2), path=r["path"]), r["modification_time"]))
    return out


def _mark_processed(spark: SparkSession, storage: Storage, pending, run_id: str) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [(f.path, mtime, run_id, now) for f, mtime in pending]
    storage.append(spark.createDataFrame(rows, LOG_SCHEMA), INGEST_LOG)


def run_incremental(
    spark: SparkSession,
    storage: Storage,
    raw_dir: str,
    checkpoint_dir: str | None = None,
    use_autoloader: bool | None = None,
    allow_overwrites: bool = False,
    max_quarantine_rate: float = MAX_QUARANTINE_RATE,
) -> PipelineResult | None:
    """Discover new files, process them, record them. Returns None if nothing was new.

    ``use_autoloader``: None = Auto Loader on Databricks catalog tables, listing otherwise.
    """
    if use_autoloader is None:
        use_autoloader = storage.mode == "catalog"
    if use_autoloader:
        if not checkpoint_dir:
            raise ValueError("Auto Loader needs a checkpoint_dir, e.g. /Volumes/<catalog>/<schema>/checkpoints/manifest")
        discover_with_autoloader(spark, storage, raw_dir, checkpoint_dir, allow_overwrites)
    else:
        discover_by_listing(spark, storage, raw_dir, allow_overwrites)

    pending = pending_files(storage)
    if not pending:
        return None
    files = [f for f, _ in pending]
    result = run_pipeline(spark, storage, raw_dir, files=files, max_quarantine_rate=max_quarantine_rate)
    _mark_processed(spark, storage, pending, result.run_id)
    return result


def ingest_status(storage: Storage) -> DataFrame:
    """Every file seen, and when (or whether) it was processed."""
    manifest = storage.read(MANIFEST)
    if not storage.exists(INGEST_LOG):
        return manifest.withColumn("run_id", F.lit(None).cast("string")).withColumn(
            "processed_at", F.lit(None).cast("timestamp"))
    log = storage.read(INGEST_LOG)
    return manifest.join(log, ["path", "modification_time"], "left").orderBy("file_name", "modification_time")
