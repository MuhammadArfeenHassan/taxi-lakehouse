# Databricks notebook source
# MAGIC %md
# MAGIC # NYC taxi lakehouse: incremental run (Auto Loader)
# MAGIC
# MAGIC Processes **only files that are new** in the raw volume since the last successful run.
# MAGIC Schedule this notebook as a job (daily, or with a file arrival trigger on the volume if your workspace offers it):
# MAGIC drop next month's files into the volume and the next run picks them up.
# MAGIC
# MAGIC 1. **Auto Loader** lists the volume and appends each new trip file to `ops_file_manifest`. Its checkpoint
# MAGIC    makes sure every file is recorded exactly once.
# MAGIC 2. Files in the manifest but not yet in `ops_ingest_log` go through the normal pipeline (bronze → silver → gold,
# MAGIC    with all quality checks). Only after it succeeds are they written to `ops_ingest_log`.
# MAGIC    If a quality gate stops the run, those files stay pending and are retried next time.
# MAGIC
# MAGIC The first incremental run also picks up files that are already in the volume. That's safe: each month is replaced, never duplicated.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog (blank = current)")
dbutils.widgets.text("schema", "taxi", "Schema")
dbutils.widgets.text("volume", "raw", "Volume with the raw files")
dbutils.widgets.text("checkpoint_volume", "checkpoints", "Volume for Auto Loader's checkpoint")
dbutils.widgets.dropdown("allow_overwrites", "false", ["false", "true"], "Reprocess re-uploaded files")
dbutils.widgets.text("max_quarantine_rate", "0.20", "Stop if a batch quarantines more than")
dbutils.widgets.text("src_path", "", "Path to the repo's src folder (blank = find it)")

# COMMAND ----------

# Setup: schema, volumes, and the code.
import os
import sys

catalog = dbutils.widgets.get("catalog").strip() or spark.sql("SELECT current_catalog()").first()[0]
schema = dbutils.widgets.get("schema").strip() or "taxi"
volume = dbutils.widgets.get("volume").strip() or "raw"
ckpt_volume = dbutils.widgets.get("checkpoint_volume").strip() or "checkpoints"

try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
except Exception as exc:  # e.g. no permission to create schemas: fall back to the default schema
    print(f"Couldn't create schema {schema} ({exc.__class__.__name__}); using 'default'.")
    schema = "default"
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{ckpt_volume}`")
raw_dir = f"/Volumes/{catalog}/{schema}/{volume}"
checkpoint_dir = f"/Volumes/{catalog}/{schema}/{ckpt_volume}/file_manifest"


def find_src() -> str:
    candidates = []
    if dbutils.widgets.get("src_path").strip():
        candidates.append(dbutils.widgets.get("src_path").strip())
    try:
        nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        candidates.append(os.path.join("/Workspace" + os.path.dirname(os.path.dirname(nb)), "src"))
    except Exception:
        pass
    candidates.append(os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
    for c in candidates:
        if os.path.isdir(os.path.join(c, "lakehouse")):
            return c
    raise RuntimeError(
        "Couldn't find the repo's src folder. Fill in the src_path widget, e.g. "
        "/Workspace/Users/<you>/taxi-lakehouse/src"
    )


src = find_src()
if src not in sys.path:
    sys.path.insert(0, src)
print(f"Tables go to:      {catalog}.{schema}")
print(f"Watching:          {raw_dir}")
print(f"Checkpoint:        {checkpoint_dir}")
print(f"Code from:         {src}")

# COMMAND ----------

# Discover new files with Auto Loader, then process them.
from lakehouse import DataQualityError, Storage
from lakehouse.incremental import ingest_status, run_incremental

storage = Storage(spark, f"{catalog}.{schema}", mode="catalog", table_format="delta")
try:
    result = run_incremental(
        spark,
        storage,
        raw_dir,
        checkpoint_dir=checkpoint_dir,
        allow_overwrites=dbutils.widgets.get("allow_overwrites") == "true",
        max_quarantine_rate=float(dbutils.widgets.get("max_quarantine_rate")),
    )
except DataQualityError as exc:
    print(f"STOPPED by a data-quality gate. Silver and gold were not changed; the files stay pending.\n{exc}")
    raise

if result is None:
    print("No new files since the last run. Nothing to do.")
else:
    print(result.summary())

# COMMAND ----------

# Every file Auto Loader has seen, and when it was processed (blank = still pending).
display(ingest_status(storage).select("file_name", "size_bytes", "modification_time", "discovered_at", "run_id", "processed_at"))

# COMMAND ----------

# Data quality for this run (skipped if nothing was new).
if result is not None:
    display(
        spark.sql(f"""
            SELECT service, source_month, check_name, severity, status, failed_rows, total_rows,
                   round(100 * failed_pct, 3) AS failed_pct, detail
            FROM `{catalog}`.`{schema}`.dq_results
            WHERE run_id = '{result.run_id}'
            ORDER BY status = 'pass', service, source_month, check_name
        """)
    )
