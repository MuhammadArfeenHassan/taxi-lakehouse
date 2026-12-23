import pyspark.sql.functions as F
import pytest

from lakehouse import DataQualityError, run_pipeline
from lakehouse.bronze import standardize_raw
from synthetic import DUPLICATES_PER_FILE, QUARANTINE_PER_FILE, WARN_PER_FILE, make_raw

N = 120  # clean trips per service-month


@pytest.fixture
def raw(tmp_path):
    return make_raw(str(tmp_path / "raw"), months=("2024-01", "2024-02"), n=N)


def _counts_by_batch(df):
    return {(r["service"], r["source_month"]): r["count"] for r in df.groupBy("service", "source_month").count().collect()}


def test_every_planted_problem_is_handled(spark, storage_factory, raw):
    st = storage_factory()
    run_pipeline(spark, st, raw)

    silver = _counts_by_batch(st.read("silver_trips"))
    quarantine = _counts_by_batch(st.read("silver_quarantine"))
    for service in ("yellow", "green"):
        for month in ("2024-01", "2024-02"):
            assert silver[(service, month)] == N + WARN_PER_FILE
            assert quarantine[(service, month)] == QUARANTINE_PER_FILE

    # every quarantined row says why, and only quarantine rules send rows there
    q = st.read("silver_quarantine")
    assert q.filter(F.size("dq_failed_rules") == 0).count() == 0
    reasons = {r[0] for r in q.select(F.explode("dq_failed_rules")).collect()}
    assert {"amounts_non_negative", "dropoff_after_pickup", "pickup_in_file_month", "pickup_zone_known",
            "distance_valid", "duration_under_24h", "pickup_present"} <= reasons

    # warned rows stay in silver, tagged
    warned = {r[0] for r in st.read("silver_trips").select(F.explode("dq_warnings")).collect()}
    assert {"passenger_count_plausible", "zone_identified", "total_adds_up"} <= warned


def test_dq_results_log_every_check(spark, storage_factory, raw):
    st = storage_factory()
    r = run_pipeline(spark, st, raw)
    dq = st.read("dq_results").filter(F.col("run_id") == r.run_id)
    dups = dq.filter(F.col("check_name") == "duplicates_removed").collect()
    assert len(dups) == 4 and all(d["failed_rows"] == DUPLICATES_PER_FILE for d in dups)
    assert dq.filter(F.col("status") == "fail").count() == 0
    assert dq.filter(F.col("layer") == "gold").count() == 4  # 2 reconciliation checks x 2 services


def test_rerunning_a_month_replaces_it(spark, storage_factory, raw):
    st = storage_factory()
    run_pipeline(spark, st, raw)
    before = {t: st.read(t).count() for t in ("bronze_yellow", "silver_trips", "silver_quarantine", "gold_hourly_demand")}
    run_pipeline(spark, st, raw, months=["2024-01"])
    run_pipeline(spark, st, raw)
    after = {t: st.read(t).count() for t in before}
    assert before == after
    # the log keeps every run
    assert st.read("dq_results").select("run_id").distinct().count() == 3


def test_new_month_leaves_old_months_alone(spark, storage_factory, tmp_path):
    raw = make_raw(str(tmp_path / "raw2"), months=("2024-01", "2024-02"), n=N)
    st = storage_factory()
    run_pipeline(spark, st, raw, months=["2024-01"])
    jan = st.read("silver_trips").filter(F.col("source_month") == "2024-01").count()
    run_pipeline(spark, st, raw, months=["2024-02"])
    silver = _counts_by_batch(st.read("silver_trips"))
    assert silver[("yellow", "2024-01")] + silver[("green", "2024-01")] == jan
    assert silver[("yellow", "2024-02")] == N + WARN_PER_FILE


def test_schema_drift_is_absorbed(spark, storage_factory, raw):
    st = storage_factory()
    run_pipeline(spark, st, raw)
    s = st.read("silver_trips")
    yellow = s.filter("service = 'yellow'")
    # 'Airport_fee' (Jan) and 'airport_fee' (Feb) both land in airport_fee
    assert yellow.filter("source_month = '2024-01' AND airport_fee IS NULL").count() == 0
    assert yellow.filter("source_month = '2024-02' AND airport_fee IS NULL").count() == 0
    # cbd_congestion_fee only exists from Feb
    assert s.filter("source_month = '2024-01' AND cbd_congestion_fee IS NOT NULL").count() == 0
    assert s.filter("source_month = '2024-02' AND cbd_congestion_fee IS NULL").count() == 0
    # green-only and yellow-only columns
    assert s.filter("service = 'green' AND airport_fee IS NOT NULL").count() == 0
    assert s.filter("service = 'yellow' AND trip_type IS NOT NULL").count() == 0


def test_bad_batch_stops_the_run_and_keeps_last_good_data(spark, storage_factory, tmp_path):
    st = storage_factory()
    good = make_raw(str(tmp_path / "good"), months=("2024-01",), n=N)
    run_pipeline(spark, st, good)
    silver_before = st.read("silver_trips").count()
    gold_before = st.read("gold_daily_zone_summary").count()

    broken = make_raw(str(tmp_path / "broken"), months=("2024-01",), n=N, seed=1, bad_fare_share=0.5)
    with pytest.raises(DataQualityError, match="quarantine_rate"):
        run_pipeline(spark, st, broken)

    assert st.read("silver_trips").count() == silver_before
    assert st.read("gold_daily_zone_summary").count() == gold_before
    failed = st.read("dq_results").filter("status = 'fail'").collect()
    assert {r["check_name"] for r in failed} == {"quarantine_rate"}


def test_gold_adds_up(spark, storage_factory, raw):
    st = storage_factory()
    run_pipeline(spark, st, raw)
    silver = st.read("silver_trips")
    daily = st.read("gold_daily_zone_summary")
    hourly = st.read("gold_hourly_demand")
    n = silver.count()
    assert daily.agg(F.sum("trips")).first()[0] == n
    assert hourly.agg(F.sum("trips")).first()[0] == n
    assert abs(daily.agg(F.sum("revenue")).first()[0] - silver.agg(F.sum("total_amount")).first()[0]) < 1.0
    assert hourly.filter((F.col("pickup_hour") < 0) | (F.col("pickup_hour") > 23)).count() == 0


def test_standardize_raw_lowercases_and_casts(spark):
    df = spark.createDataFrame([(1, "2.0", 3)], ["VendorID", "Airport_fee", "brand_new_column"])
    out = standardize_raw(df)
    assert out.columns == ["vendorid", "airport_fee", "brand_new_column"]
    assert dict(out.dtypes) == {"vendorid": "bigint", "airport_fee": "double", "brand_new_column": "bigint"}


def test_missing_files_are_a_clear_error(spark, storage_factory, tmp_path):
    (tmp_path / "empty").mkdir()
    with pytest.raises(FileNotFoundError, match="No TLC files"):
        run_pipeline(spark, storage_factory(), str(tmp_path / "empty"))
