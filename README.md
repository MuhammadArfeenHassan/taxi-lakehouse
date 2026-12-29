# NYC taxi lakehouse: a data pipeline that doesn't trust its input

![tests](https://github.com/MuhammadArfeenHassan/taxi-lakehouse/actions/workflows/tests.yml/badge.svg)

A Databricks / Delta Lake pipeline that takes NYC's public taxi trip files and turns them into
tables you can trust for dashboards and models. It's built around the problems real source
data has: two sources with different schemas, files that change layout over the years,
duplicates, impossible trips, and the occasional broken month.

- **Bronze → silver → gold** (medallion architecture) on Delta Lake
- **Two sources unified**: yellow and green cabs report the same trips with different columns
- **Schema drift handled**: renamed columns, changed types and new fees across years
- **13 data-quality rules**: bad rows go to a quarantine table with the reasons, never silently dropped
- **Quality gates**: a batch that looks broken stops the run before it reaches silver or gold
- **Idempotent**: rerunning a month replaces it, so reruns never double-count
- **Incremental with Auto Loader**: a scheduled run processes only files that are new since the last success
- **Reconciliation**: gold has to add up to silver, or the run fails
- **Every check logged** to a `dq_results` table, so quality can be tracked over time
- **Tested**: 14 tests on fake files with known problems planted, run by GitHub Actions on every push

<!-- TODO after running on real data: add 2-3 lines with real numbers, e.g.
"On January-March 2024 (X million trips), the pipeline quarantined Y% of rows; the top reasons were ..." -->

## How it works

```mermaid
flowchart LR
    Y[yellow_tripdata_YYYY-MM.parquet] --> BY[bronze_yellow]
    G[green_tripdata_YYYY-MM.parquet] --> BG[bronze_green]
    Z[taxi_zone_lookup.csv] --> DZ[dim_zones]
    BY --> S{row rules +<br/>batch gates}
    BG --> S
    DZ --> S
    S -->|clean| ST[silver_trips]
    S -->|broke a rule| SQ[silver_quarantine]
    S -->|every check| DQ[(dq_results)]
    ST --> GD[gold_daily_zone_summary]
    ST --> GH[gold_hourly_demand]
    GD -->|reconcile| DQ
```

| Layer | Table | What's in it |
|---|---|---|
| Bronze | `bronze_yellow`, `bronze_green` | Raw rows as published, column names lowercased, types made stable, plus source file, month, run id and load time. Partitioned by month. |
| Silver | `silver_trips` | Both services in one schema, deduplicated, with zone names, trip duration, a `trip_id` and any warnings (`dq_warnings`). |
| Silver | `silver_quarantine` | Rows that broke a quarantine rule, with every rule they broke (`dq_failed_rules`). |
| Gold | `gold_daily_zone_summary` | Trips, revenue, average fare, duration, speed and card tip rate per service, day and pickup zone. |
| Gold | `gold_hourly_demand` | Trips per service, zone, day and hour: a time series ready for a demand-forecasting model. |
| Ops | `dq_results` | One row per check per service-month per run: pass, warn, quarantined or fail. |
| Ops | `ops_file_manifest` | Every raw trip file Auto Loader has found: path, size, modification time. |
| Ops | `ops_ingest_log` | Files the pipeline has processed successfully, and in which run. |

## Data quality

**Row rules** run on every trip. Quarantine rules move the row to `silver_quarantine`;
warn rules keep it in silver and tag it.

| Rule | Severity | Checks that |
|---|---|---|
| `pickup_present` | quarantine | Pickup and dropoff times are recorded |
| `dropoff_after_pickup` | quarantine | The trip ends after it starts |
| `duration_under_24h` | quarantine | No trip lasts a day or more |
| `pickup_in_file_month` | quarantine | Pickup falls in the month the file is for (1 day of slack at each end) |
| `distance_valid` | quarantine | Distance between 0 and 200 miles |
| `amounts_non_negative` | quarantine | No negative fares or totals (reversals and voids) |
| `pickup_zone_known` | quarantine | Pickup zone exists in the zone lookup |
| `dropoff_zone_known` | quarantine | Dropoff zone exists in the zone lookup |
| `passenger_count_plausible` | warn | Driver-entered passenger count is 1-8 (often 0 in practice) |
| `zone_identified` | warn | Pickup and dropoff are real NYC zones, not 'Unknown' or outside NYC |
| `total_adds_up` | warn | Total equals the sum of its parts, within 5 cents (allowing for the vendor habits below) |
| `extra_itemized` | warn | The $1 overnight or $2.50 rush-hour surcharge is in `extra`, not only in the total |
| `payment_type_known` | warn | Payment type is a documented code |

**A finding from the 2026 data.** The first version of `total_adds_up` failed on about 40% of
yellow trips. Splitting the gap by vendor showed it wasn't bad data but two reporting habits:
vendor 1's meters repeat the congestion, CBD and airport fees inside `extra` (every gap was
exactly a sum of those fees, e.g. -$3.25 = $2.50 + $0.75), and vendor 2's meters often leave
the $2.50 rush-hour or $1 overnight surcharge out of `extra` while still charging it in the total.
The rule now accepts the first habit, the second is counted by its own `extra_itemized` rule, and
gaps that neither explains still fail. Revenue in gold uses `total_amount`, so it was never affected.

**Batch gates** run on each service-month before anything is written. If a month's file
is empty, or more than 20% of its rows would be quarantined (which usually means the source
changed, not that 20% of trips are bad), the run stops. Silver and gold keep their last good
version, and the failed check is still written to `dq_results` so you can see why.

**Reconciliation**: after gold is rebuilt, its trip counts and revenue must match silver.

`sql/dq_dashboard.sql` has queries for a data-quality dashboard on top of `dq_results`.

## Incremental runs with Auto Loader

`notebooks/run_incremental.py` is the one to schedule. Each run:

1. **Discovers.** Auto Loader lists the raw volume (`binaryFile` format, without reading
   file contents) and appends every new trip file to `ops_file_manifest`. Its checkpoint
   records each file exactly once, even if a run crashes halfway.
2. **Processes.** Files in the manifest that aren't in `ops_ingest_log` go through the
   normal pipeline with all its quality checks. Only after the run succeeds are they
   added to the log. If a gate stops the run, they stay pending and are retried next time.

Discovery and processing are separate on purpose. The usual pattern, processing inside
Auto Loader's stream with `foreachBatch`, runs that code in a separate process on
serverless compute, where this repo's code can't be imported. The month-level gates
and reconciliation also need a whole batch, not a stream.

A file re-uploaded under the same name (the TLC sometimes republishes a month with
corrections) is picked up again only with **allow_overwrites** on. That's safe here
because each month is replaced as a whole, never appended twice.

Locally, `python scripts/run_local.py --incremental` does the same with a directory
listing in place of Auto Loader.

## Run it on Databricks (Free Edition works)

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. **Workspace → Create → Git folder**, paste this repo's URL.
3. Open `notebooks/run_pipeline.py` and run the first two cells. They create the schema
   and a volume and print the folder to upload into.
4. Download a few months from the [TLC trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
   (or run `python scripts/download_data.py --months 2024-01 2024-02 2024-03` on your laptop),
   plus `taxi_zone_lookup.csv`. Upload them to the volume through **Catalog Explorer**.
   Free Edition can't download from the internet in code, so this step is manual.
5. Run the rest of the notebook. To add or reprocess a month, set the **months** widget and run again.
6. To run it on a schedule: **Jobs & Pipelines → Create job**, add `notebooks/run_incremental.py`
   as a task, and set a schedule. Then new months only need to be uploaded to the volume.

## Run it locally

Needs Python 3.10+ and Java 17+. On Windows, use WSL: Spark needs extra Hadoop files to
write to disk on native Windows.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python scripts/download_data.py --months 2024-01 2024-02
python scripts/run_local.py                  # Delta tables in data/lake (fetches Delta's jars once)
python scripts/run_local.py --months 2024-02 # reprocess one month
python scripts/run_local.py --incremental    # only files that are new since the last run
python -m pytest                             # ~2 minutes, no download needed
```

## Design decisions

- **Quarantine instead of drop.** A dropped row is invisible; a quarantined row can be
  counted, explained and fixed upstream. Every quarantined row lists every rule it broke.
- **Gate the batch, not just the row.** Row rules can't tell "a few bad trips" from "the
  source changed its format". A quarantine rate far above normal can, and stopping there
  keeps bad data out of the tables people use.
- **Partition by service-month and replace whole partitions.** Delta's `replaceWhere`
  swaps a month in one atomic write, so reruns and backfills are safe and old months are
  never touched.
- **Light bronze.** Bronze only lowercases names and fixes types, so it can always be
  replayed into a new silver if the rules change.
- **Tests run on Parquet, production runs on Delta.** The storage layer hides the
  difference, so the tests need no extra jars and run in CI in about two minutes.
  Set `LAKEHOUSE_TEST_FORMAT=delta` to run them on Delta.

## Project layout

```
src/lakehouse/
  storage.py    Delta / Parquet tables, by path or Unity Catalog name; idempotent partition replace
  bronze.py     land raw monthly files; schema standardization
  schema.py     raw types and the unified silver schema
  silver.py     unify, enrich, dedupe, apply rules, write silver + quarantine
  quality.py    row rules, batch gates, dq_results
  gold.py       gold tables and reconciliation
  pipeline.py   run_pipeline(): the whole flow
  incremental.py  Auto Loader discovery, file manifest and ingest log, run_incremental()
notebooks/run_pipeline.py      Databricks notebook: process chosen months
notebooks/run_incremental.py   Databricks notebook: process only new files (schedule this one)
scripts/                    download_data.py, run_local.py
sql/dq_dashboard.sql        dashboard queries
tests/                      fake TLC files with planted problems + tests
```

## Data

NYC Taxi & Limousine Commission, [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
