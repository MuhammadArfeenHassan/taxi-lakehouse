# Databricks notebook source
# MAGIC %md
# MAGIC # NYC taxi lakehouse: run the pipeline
# MAGIC
# MAGIC Raw TLC files (yellow + green) in a Unity Catalog volume → **bronze** → **silver** (+ **quarantine**) → **gold**,
# MAGIC with every data-quality check logged to `dq_results`.
# MAGIC
# MAGIC **First time:**
# MAGIC 1. Run the setup cell below. It creates the schema and a volume and prints the folder to upload into.
# MAGIC 2. Upload `taxi_zone_lookup.csv` and the monthly files (`yellow_tripdata_2024-01.parquet`, `green_tripdata_2024-01.parquet`, ...)
# MAGIC    to that volume: **Catalog → your catalog → schema → volume → Upload to this volume**.
# MAGIC    Free Edition can't download them from code, so get them from the TLC site (or run `scripts/download_data.py` on your laptop).
# MAGIC 3. Run the rest of the notebook. To reprocess or add a month, set **months** and run again; it's safe to rerun.

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog (blank = current)")
dbutils.widgets.text("schema", "taxi", "Schema")
dbutils.widgets.text("volume", "raw", "Volume with the raw files")
dbutils.widgets.text("months", "", "Months, e.g. 2024-01,2024-02 (blank = all files)")
dbutils.widgets.text("max_quarantine_rate", "0.20", "Stop if a batch quarantines more than")
dbutils.widgets.text("src_path", "", "Path to the repo's src folder (blank = find it)")

# COMMAND ----------

# Setup: schema, volume, and the code.
import os
import sys

catalog = dbutils.widgets.get("catalog").strip() or spark.sql("SELECT current_catalog()").first()[0]
schema = dbutils.widgets.get("schema").strip() or "taxi"
volume = dbutils.widgets.get("volume").strip() or "raw"

try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
except Exception as exc:  # e.g. no permission to create schemas: fall back to the default schema
    print(f"Couldn't create schema {schema} ({exc.__class__.__name__}); using 'default'.")
    schema = "default"
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}`")
raw_dir = f"/Volumes/{catalog}/{schema}/{volume}"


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

files = sorted(os.listdir(raw_dir))
print(f"Tables go to:  {catalog}.{schema}")
print(f"Raw files in:  {raw_dir}")
print(f"Code from:     {src}")
print(f"Files found:   {len(files)}")
for f in files:
    print("   ", f)

# COMMAND ----------

# Run the pipeline.
from lakehouse import DataQualityError, Storage, run_pipeline

months = [m.strip() for m in dbutils.widgets.get("months").split(",") if m.strip()] or None
storage = Storage(spark, f"{catalog}.{schema}", mode="catalog", table_format="delta")

try:
    result = run_pipeline(
        spark, storage, raw_dir, months, max_quarantine_rate=float(dbutils.widgets.get("max_quarantine_rate"))
    )
    print(result.summary())
except DataQualityError as exc:
    print(f"STOPPED by a data-quality gate. Silver and gold were not changed.\n{exc}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality for this run

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT service, source_month, check_name, severity, status, failed_rows, total_rows,
               round(100 * failed_pct, 3) AS failed_pct, detail
        FROM `{catalog}`.`{schema}`.dq_results
        WHERE run_id = '{result.run_id}'
        ORDER BY status = 'pass', service, source_month, check_name
    """)
)

# COMMAND ----------

# Why rows were quarantined
display(
    spark.sql(f"""
        SELECT service, source_month, rule, count(*) AS rows
        FROM `{catalog}`.`{schema}`.silver_quarantine
        LATERAL VIEW explode(dq_failed_rules) r AS rule
        GROUP BY ALL
        ORDER BY rows DESC
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT service, pickup_borough, pickup_zone, sum(trips) AS trips, round(sum(revenue), 0) AS revenue,
               round(sum(revenue) / sum(trips), 2) AS revenue_per_trip
        FROM `{catalog}`.`{schema}`.gold_daily_zone_summary
        GROUP BY ALL
        ORDER BY trips DESC
        LIMIT 20
    """)
)

# COMMAND ----------

# Demand by hour of day (a natural chart: line, x = pickup_hour, y = trips, series = service)
display(
    spark.sql(f"""
        SELECT service, pickup_hour, sum(trips) AS trips
        FROM `{catalog}`.`{schema}`.gold_hourly_demand
        GROUP BY ALL
        ORDER BY service, pickup_hour
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Lake: every run is a version
# MAGIC Each rerun of a month is one atomic `replaceWhere` write, so the table history shows exactly what changed,
# MAGIC and an earlier version can be queried or restored.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY `{catalog}`.`{schema}`.silver_trips").select(
    "version", "timestamp", "operation", "operationParameters", "operationMetrics"))
