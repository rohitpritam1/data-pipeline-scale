"""Data-quality rules on tiny synthetic frames, for both engines."""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipeline import rules
from pipeline.engines import duckdb_engine, polars_engine, polars_lazy_engine
from pipeline.tables import BRONZE_SCHEMA

ENGINES = [duckdb_engine, polars_engine, polars_lazy_engine]
ZONES = list(range(1, 266))
D = dt.datetime(2024, 3, 10, 12, 0, 0)


def row(rid, **kw):
    r = dict(_row_id=rid, _source_file="t.parquet", pickup_ts=D, dropoff_ts=D + dt.timedelta(minutes=10),
             store_and_fwd_flag="N", vendor_id=1, passenger_count=1, ratecode_id=1, pu_zone_id=100, do_zone_id=200,
             payment_type=1, trip_distance=2.0, fare_amount=10.0, extra=0.0, mta_tax=0.5, tip_amount=1.0,
             tolls_amount=0.0, improvement_surcharge=1.0, total_amount=12.5, congestion_surcharge=2.5, airport_fee=0.0)
    r.update(kw)
    return r


def run_silver(engine, rows, tmp_path: Path):
    src = tmp_path / "b.parquet"
    cols = {f.name: [r[f.name] for r in rows] for f in BRONZE_SCHEMA}
    pq.write_table(pa.table(cols, schema=BRONZE_SCHEMA), src)
    s, q = tmp_path / "s.parquet", tmp_path / "q.parquet"
    res = engine.silver([src], "2024-03-01 00:00:00", "2024-04-01 00:00:00", ZONES, s, q, tmp_path / "spill")
    return res, pq.read_table(s).to_pylist(), pq.read_table(q).to_pylist()


CASES = [  # (rule code, overrides making exactly that rule fail)
    ("NULL_REQUIRED_FIELD", dict(fare_amount=None)),
    ("PICKUP_OUT_OF_PERIOD", dict(pickup_ts=dt.datetime(2002, 12, 31), dropoff_ts=dt.datetime(2002, 12, 31, 0, 5))),
    ("DROPOFF_BEFORE_PICKUP", dict(dur=dt.timedelta(minutes=-5))),
    ("DURATION_TOO_LONG", dict(dur=dt.timedelta(hours=25))),
    ("NEGATIVE_AMOUNT", dict(fare_amount=-5.0, total_amount=-7.0)),
    ("FARE_OUTLIER", dict(fare_amount=2000.0, total_amount=2003.0)),
    ("DISTANCE_INVALID", dict(trip_distance=-3.0)),
    ("ZERO_DISTANCE_WITH_FARE", dict(trip_distance=0.0)),
    ("ZONE_OUT_OF_RANGE", dict(pu_zone_id=999)),
    ("PASSENGER_OUTLIER", dict(passenger_count=9)),
]


@pytest.mark.parametrize("engine", ENGINES, ids=lambda e: e.NAME)
def test_each_rule_quarantines_with_its_reason(engine, tmp_path):
    rows = [row(0), row(1, pickup_ts=D + dt.timedelta(hours=1), dropoff_ts=D + dt.timedelta(hours=1, minutes=9))]
    for i, (_, kw) in enumerate(CASES, start=2):
        # make every row distinct so the duplicate rule never fires by accident
        kw = dict(kw)
        if "pickup_ts" not in kw:
            kw["pickup_ts"] = D + dt.timedelta(hours=i)
            kw["dropoff_ts"] = kw["pickup_ts"] + kw.pop("dur", dt.timedelta(minutes=9))
        rows.append(row(i, **kw))
    res, silver, quar = run_silver(engine, rows, tmp_path)
    assert res == {"rows_in": len(rows), "rows_silver": 2, "rows_quarantine": len(CASES)}
    got = {q["_row_id"]: q["reason_primary"] for q in quar}
    for i, (code, _) in enumerate(CASES, start=2):
        assert got[i] == code, f"row {i}: expected {code}, got {got[i]}"
    assert sorted(s["_row_id"] for s in silver) == [0, 1]


@pytest.mark.parametrize("engine", ENGINES, ids=lambda e: e.NAME)
def test_boundaries_are_kept(engine, tmp_path):
    """Passenger count 0 or null, distance 0 with zero fare, and a trip of exactly 24h are NOT quarantined."""
    rows = [
        row(0, passenger_count=0), row(1, passenger_count=None, pickup_ts=D + dt.timedelta(hours=1),
                                       dropoff_ts=D + dt.timedelta(hours=1, minutes=5)),
        row(2, trip_distance=0.0, fare_amount=0.0, total_amount=0.0, pickup_ts=D + dt.timedelta(hours=2),
            dropoff_ts=D + dt.timedelta(hours=2, minutes=1)),
        row(3, pickup_ts=D + dt.timedelta(hours=3), dropoff_ts=D + dt.timedelta(hours=27)),
        row(4, passenger_count=8, pickup_ts=D + dt.timedelta(hours=4), dropoff_ts=D + dt.timedelta(hours=4, minutes=3)),
    ]
    res, silver, quar = run_silver(engine, rows, tmp_path)
    assert res["rows_silver"] == 5 and res["rows_quarantine"] == 0


@pytest.mark.parametrize("engine", ENGINES, ids=lambda e: e.NAME)
def test_duplicates_keep_first_and_nothing_vanishes(engine, tmp_path):
    rows = [row(0), row(1), row(2), row(3, pickup_ts=D + dt.timedelta(hours=1),
                                     dropoff_ts=D + dt.timedelta(hours=1, minutes=3))]
    res, silver, quar = run_silver(engine, rows, tmp_path)
    assert res["rows_in"] == res["rows_silver"] + res["rows_quarantine"] == 4
    assert sorted(s["_row_id"] for s in silver) == [0, 3]
    assert [(q["_row_id"], q["reason_primary"]) for q in quar] == [(1, "DUPLICATE"), (2, "DUPLICATE")]


@pytest.mark.parametrize("engine", ENGINES, ids=lambda e: e.NAME)
def test_all_failing_reasons_are_recorded(engine, tmp_path):
    rows = [row(0, fare_amount=-5.0, total_amount=-5.0, trip_distance=0.0, passenger_count=20)]
    _, _, quar = run_silver(engine, rows, tmp_path)
    assert quar[0]["reason_primary"] == "NEGATIVE_AMOUNT"
    assert set(quar[0]["reasons"].split("|")) == {"NEGATIVE_AMOUNT", "PASSENGER_OUTLIER"}


def test_rule_tables_are_consistent():
    assert rules.CODES[-1] == "DUPLICATE"
    assert set(rules.duckdb_flags("2024-03-01 00:00:00", "2024-04-01 00:00:00", ZONES)) == set(rules.CODES[:-1])
    assert set(rules.polars_flags("2024-03-01 00:00:00", "2024-04-01 00:00:00", ZONES)) == set(rules.CODES[:-1])


def test_lazy_engine_dedup_across_files_uses_scan_order_not_row_id(tmp_path):
    """Row ids restart in every bronze file. A repeat in file B of a trip in file A is a duplicate, and an
    unrelated trip that happens to share a row id with a trip in file A is not."""
    def write(name, rows):
        p = tmp_path / name
        pq.write_table(pa.table({f.name: [r[f.name] for r in rows] for f in BRONZE_SCHEMA}, schema=BRONZE_SCHEMA), p)
        return p

    other = dict(pickup_ts=D + dt.timedelta(hours=5), dropoff_ts=D + dt.timedelta(hours=5, minutes=4))
    a = write("a.parquet", [row(0), row(1, **other)])
    b = write("b.parquet", [row(0, pickup_ts=D + dt.timedelta(hours=7), dropoff_ts=D + dt.timedelta(hours=7, minutes=4)),
                            row(1)])                      # row(1) here repeats row(0) of file a
    s, q = tmp_path / "s.parquet", tmp_path / "q.parquet"
    res = polars_lazy_engine.silver([a, b], "2024-03-01 00:00:00", "2024-04-01 00:00:00", ZONES, s, q, tmp_path / "x")
    assert res == {"rows_in": 4, "rows_silver": 3, "rows_quarantine": 1}
    quar = pq.read_table(q).to_pylist()
    assert [(r["_row_id"], r["reason_primary"]) for r in quar] == [(1, "DUPLICATE")]
