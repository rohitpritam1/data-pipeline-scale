"""Shared fixtures: a tiny synthetic raw file in the real TLC layout, and a sandboxed lake."""
from __future__ import annotations

import datetime as dt
import random
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pipeline import config as C  # noqa: E402

RAW_SCHEMA = pa.schema([
    ("VendorID", pa.int32()), ("tpep_pickup_datetime", pa.timestamp("us")),
    ("tpep_dropoff_datetime", pa.timestamp("us")), ("passenger_count", pa.int64()),
    ("trip_distance", pa.float64()), ("RatecodeID", pa.int64()), ("store_and_fwd_flag", pa.string()),
    ("PULocationID", pa.int32()), ("DOLocationID", pa.int32()), ("payment_type", pa.int64()),
    ("fare_amount", pa.float64()), ("extra", pa.float64()), ("mta_tax", pa.float64()),
    ("tip_amount", pa.float64()), ("tolls_amount", pa.float64()), ("improvement_surcharge", pa.float64()),
    ("total_amount", pa.float64()), ("congestion_surcharge", pa.float64()), ("Airport_fee", pa.float64()),
])


def make_raw(path: Path, month: str, n: int = 3000, seed: int = 7) -> dict[str, int]:
    """n good rows plus one row per rule violation and one exact duplicate. Returns expected counts."""
    rnd = random.Random(seed)
    y, m = map(int, month.split("-"))
    rows = []

    def trip(day=None, **kw):
        d = dt.datetime(y, m, day or rnd.randint(1, 28), rnd.randint(0, 23), rnd.randint(0, 59), rnd.randint(0, 59))
        dur = rnd.randint(120, 3000)
        dist = round(rnd.uniform(0.3, 12), 2)
        fare = round(3 + dist * 3.1, 2)
        tip = round(fare * rnd.choice([0, 0.1, 0.2]), 2)
        r = dict(VendorID=rnd.choice([1, 2]), tpep_pickup_datetime=d,
                 tpep_dropoff_datetime=d + dt.timedelta(seconds=dur), passenger_count=rnd.randint(1, 4),
                 trip_distance=dist, RatecodeID=1, store_and_fwd_flag="N", PULocationID=rnd.randint(1, 263),
                 DOLocationID=rnd.randint(1, 263), payment_type=rnd.choice([1, 2]), fare_amount=fare, extra=1.0,
                 mta_tax=0.5, tip_amount=tip, tolls_amount=0.0, improvement_surcharge=1.0,
                 total_amount=round(fare + tip + 2.5, 2), congestion_surcharge=2.5, Airport_fee=0.0)
        r.update(kw)
        return r

    for _ in range(n):
        rows.append(trip())
    bad = [
        trip(tpep_pickup_datetime=dt.datetime(2002, 12, 31, 12, 0), tpep_dropoff_datetime=dt.datetime(2002, 12, 31, 12, 9)),
        trip(tpep_dropoff_datetime=dt.datetime(y, m, 1, 0, 0, 1), tpep_pickup_datetime=dt.datetime(y, m, 1, 5, 0, 0)),
        trip(tpep_pickup_datetime=dt.datetime(y, m, 2, 1, 0, 0), tpep_dropoff_datetime=dt.datetime(y, m, 4, 1, 0, 0)),
        trip(fare_amount=-9.0, total_amount=-12.0),
        trip(fare_amount=5000.0, total_amount=5003.0),
        trip(trip_distance=-1.0),
        trip(trip_distance=0.0, fare_amount=14.0),
        trip(PULocationID=999),
        trip(passenger_count=42),
        trip(fare_amount=None),
    ]
    rows += bad
    dup = trip()
    rows += [dup, dict(dup)]
    path.parent.mkdir(parents=True, exist_ok=True)
    cols = {f.name: [r[f.name] for r in rows] for f in RAW_SCHEMA}
    pq.write_table(pa.table(cols, schema=RAW_SCHEMA), path)
    return {"rows": len(rows), "bad": len(bad), "dups": 1, "good": n + 1}


@pytest.fixture()
def lake(tmp_path, monkeypatch):
    """Point every layer at a temp dir. Raw files and the real zone lookup are provided by the test."""
    data = tmp_path / "lake"
    raw = tmp_path / "raw"
    raw.mkdir()
    # A checked-in copy of the public zone lookup, so the tests run on a clean clone with no download.
    zones = ROOT / "tests" / "fixtures" / "taxi_zone_lookup.csv"
    shutil.copy(zones, raw / "taxi_zone_lookup.csv")
    for name, val in dict(DATA=data, BRONZE_DIR=data / "bronze", SILVER_DIR=data / "silver",
                          QUAR_DIR=data / "quarantine", GOLD_DIR=data / "gold", DQ_DIR=tmp_path / "dq",
                          RAW_DIR=raw, ZONES_CSV=raw / "taxi_zone_lookup.csv").items():
        monkeypatch.setattr(C, name, val)
    monkeypatch.setenv("PIPELINE_QUIET", "1")
    from pipeline import logs
    monkeypatch.setattr(logs, "QUIET", True)
    monkeypatch.setattr(logs, "LOG_FILE", tmp_path / "log.jsonl")
    return tmp_path
