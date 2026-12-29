import os
import time

import pytest

from lakehouse import DataQualityError
from lakehouse.incremental import ingest_status, pending_files, run_incremental
from synthetic import QUARANTINE_PER_FILE, WARN_PER_FILE, make_raw

N = 80


def _silver_batches(st):
    return {(r["service"], r["source_month"]): r["count"]
            for r in st.read("silver_trips").groupBy("service", "source_month").count().collect()}


def test_second_run_with_nothing_new_does_nothing(spark, storage_factory, tmp_path):
    raw = make_raw(str(tmp_path / "raw"), months=("2024-01", "2024-02"), n=N)
    st = storage_factory()
    first = run_incremental(spark, st, raw)
    assert first.landed == {"yellow": ["2024-01", "2024-02"], "green": ["2024-01", "2024-02"]}
    before = st.read("silver_trips").count()
    assert run_incremental(spark, st, raw) is None
    assert st.read("silver_trips").count() == before
    assert ingest_status(st).filter("processed_at IS NULL").count() == 0


def test_only_the_new_month_is_processed(spark, storage_factory, tmp_path):
    raw = make_raw(str(tmp_path / "raw"), months=("2024-01",), n=N)
    st = storage_factory()
    run_incremental(spark, st, raw)
    make_raw(raw, months=("2024-02",), n=N, seed=5)  # a new month lands in the folder
    second = run_incremental(spark, st, raw)
    assert second.landed == {"yellow": ["2024-02"], "green": ["2024-02"]}
    batches = _silver_batches(st)
    assert set(batches) == {(s, m) for s in ("yellow", "green") for m in ("2024-01", "2024-02")}
    assert all(n == N + WARN_PER_FILE for n in batches.values())
    q = st.read("silver_quarantine").groupBy("service", "source_month").count().collect()
    assert all(r["count"] == QUARANTINE_PER_FILE for r in q)


def test_file_that_fails_a_gate_stays_pending(spark, storage_factory, tmp_path):
    raw = make_raw(str(tmp_path / "raw"), months=("2024-01",), n=N)
    st = storage_factory()
    run_incremental(spark, st, raw)
    make_raw(raw, months=("2024-02",), n=N, seed=7, services=("yellow",), bad_fare_share=0.5)
    with pytest.raises(DataQualityError):
        run_incremental(spark, st, raw)
    still = [f.path for f, _ in pending_files(st)]
    assert still == [os.path.join(raw, "yellow_tripdata_2024-02.parquet")]
    assert ("yellow", "2024-02") not in _silver_batches(st)


def test_reuploaded_file_is_reprocessed_only_when_allowed(spark, storage_factory, tmp_path):
    raw = make_raw(str(tmp_path / "raw"), months=("2024-01",), n=N)
    st = storage_factory()
    run_incremental(spark, st, raw)

    # the TLC republishes January with corrections: same name, different contents and time
    make_raw(str(tmp_path / "fixed"), months=("2024-01",), n=N + 10, seed=9, services=("yellow",))
    target = os.path.join(raw, "yellow_tripdata_2024-01.parquet")
    os.replace(os.path.join(tmp_path / "fixed", "yellow_tripdata_2024-01.parquet"), target)
    later = time.time() + 60
    os.utime(target, (later, later))

    assert run_incremental(spark, st, raw, allow_overwrites=False) is None
    assert _silver_batches(st)[("yellow", "2024-01")] == N + WARN_PER_FILE

    again = run_incremental(spark, st, raw, allow_overwrites=True)
    assert again.landed == {"yellow": ["2024-01"]}
    batches = _silver_batches(st)
    assert batches[("yellow", "2024-01")] == N + 10 + WARN_PER_FILE  # replaced, not added to
    assert batches[("green", "2024-01")] == N + WARN_PER_FILE         # untouched
