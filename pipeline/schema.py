"""Schema contract for the raw TLC files, and drift detection.

Policy
  * missing REQUIRED column, or a column whose type family changed  -> FAIL (month is rejected)
  * renamed-by-case column (Airport_fee vs airport_fee)             -> OK, mapped
  * missing OPTIONAL column (older years have no airport_fee)       -> WARN, filled with NULL
  * extra unknown column (new fee columns appear in later years)    -> WARN, ignored but listed
Only the Parquet footer is read, so the check costs milliseconds and runs before any data is scanned.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

# canonical name -> (raw name, type family, required)
CONTRACT: dict[str, tuple[str, str, bool]] = {
    "vendor_id": ("VendorID", "number", True),
    "pickup_ts": ("tpep_pickup_datetime", "timestamp", True),
    "dropoff_ts": ("tpep_dropoff_datetime", "timestamp", True),
    "passenger_count": ("passenger_count", "number", True),
    "trip_distance": ("trip_distance", "number", True),
    "ratecode_id": ("RatecodeID", "number", True),
    "store_and_fwd_flag": ("store_and_fwd_flag", "string", True),
    "pu_zone_id": ("PULocationID", "number", True),
    "do_zone_id": ("DOLocationID", "number", True),
    "payment_type": ("payment_type", "number", True),
    "fare_amount": ("fare_amount", "number", True),
    "extra": ("extra", "number", True),
    "mta_tax": ("mta_tax", "number", True),
    "tip_amount": ("tip_amount", "number", True),
    "tolls_amount": ("tolls_amount", "number", True),
    "improvement_surcharge": ("improvement_surcharge", "number", True),
    "total_amount": ("total_amount", "number", True),
    "congestion_surcharge": ("congestion_surcharge", "number", False),
    "airport_fee": ("Airport_fee", "number", False),
}
# Canonical (bronze) type of each column. Integers are widened to BIGINT, floats to DOUBLE.
INT_COLS = ["vendor_id", "passenger_count", "ratecode_id", "pu_zone_id", "do_zone_id", "payment_type"]
FLOAT_COLS = ["trip_distance", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
              "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee"]
BRONZE_COLS = ["pickup_ts", "dropoff_ts", "store_and_fwd_flag"] + INT_COLS + FLOAT_COLS


def _family(t: pa.DataType) -> str:
    if pa.types.is_timestamp(t):
        return "timestamp"
    if pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t):
        return "number"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "string"
    return str(t)


@dataclass
class SchemaCheck:
    file: str
    status: str = "ok"                    # ok | warn | fail
    mapping: dict[str, str | None] = field(default_factory=dict)   # canonical -> actual raw name (None = absent)
    problems: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {"file": self.file, "status": self.status, "problems": self.problems, "warnings": self.warnings}


def check_schema(path: Path) -> SchemaCheck:
    schema = pq.read_schema(path)
    actual = {f.name.lower(): f for f in schema}
    res = SchemaCheck(file=path.name)
    used: set[str] = set()
    for canon, (raw, family, required) in CONTRACT.items():
        f = actual.get(raw.lower())
        if f is None:
            res.mapping[canon] = None
            if required:
                res.problems.append(f"missing required column {raw}")
            else:
                res.warnings.append(f"optional column {raw} absent, filled with NULL")
            continue
        used.add(f.name.lower())
        res.mapping[canon] = f.name
        if f.name != raw:
            res.warnings.append(f"column {raw} arrived as {f.name}")
        got = _family(f.type)
        if got != family:
            res.problems.append(f"column {f.name} changed type family: expected {family}, got {f.type}")
    extra = [f.name for f in schema if f.name.lower() not in used]
    if extra:
        res.warnings.append(f"unknown extra columns ignored: {extra}")
    res.status = "fail" if res.problems else ("warn" if res.warnings else "ok")
    return res
