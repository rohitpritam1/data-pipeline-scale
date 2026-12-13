"""Row-level data-quality rules. One definition per rule, written twice (DuckDB SQL and Polars expression).

A row failing any rule is QUARANTINED (never silently dropped). It carries
  reason_primary : the first failing rule in priority order (each row counted once)
  reasons        : every failing rule, joined with '|'
The tests run both implementations on the same tiny frames, so the two cannot drift apart unnoticed.
"""
from __future__ import annotations

import polars as pl

# priority order matters: reason_primary is the first match
RULES: list[tuple[str, str]] = [
    ("NULL_REQUIRED_FIELD", "pickup, dropoff, distance, fare or total is null"),
    ("PICKUP_OUT_OF_PERIOD", "pickup timestamp outside the partition period (file month)"),
    ("DROPOFF_BEFORE_PICKUP", "dropoff earlier than pickup"),
    ("DURATION_TOO_LONG", "trip longer than 24 hours"),
    ("NEGATIVE_AMOUNT", "fare_amount or total_amount below zero"),
    ("FARE_OUTLIER", "fare_amount above 1000 or total_amount above 1500"),
    ("DISTANCE_INVALID", "trip_distance below 0 or above 200 miles"),
    ("ZERO_DISTANCE_WITH_FARE", "trip_distance is 0 but fare_amount is above 0"),
    ("ZONE_OUT_OF_RANGE", "pickup or dropoff zone null or not in the zone lookup"),
    ("PASSENGER_OUTLIER", "passenger_count below 0 or above 8 (null and 0 are allowed)"),
    ("DUPLICATE", "same vendor, timestamps, zones, distance and money as an earlier row"),
]
CODES = [c for c, _ in RULES]
DEDUP_KEY = ["vendor_id", "pickup_ts", "dropoff_ts", "pu_zone_id", "do_zone_id", "passenger_count",
             "trip_distance", "fare_amount", "total_amount", "tip_amount", "payment_type"]


def duckdb_flags(period_start: str, period_end: str, zone_ids: list[int]) -> dict[str, str]:
    z = ",".join(str(int(i)) for i in zone_ids)
    ps, pe = f"TIMESTAMP '{period_start}'", f"TIMESTAMP '{period_end}'"
    f = {
        "NULL_REQUIRED_FIELD": "pickup_ts IS NULL OR dropoff_ts IS NULL OR trip_distance IS NULL "
                               "OR fare_amount IS NULL OR total_amount IS NULL",
        "PICKUP_OUT_OF_PERIOD": f"pickup_ts < {ps} OR pickup_ts >= {pe}",
        "DROPOFF_BEFORE_PICKUP": "dropoff_ts < pickup_ts",
        "DURATION_TOO_LONG": "date_diff('second', pickup_ts, dropoff_ts) > 86400",
        "NEGATIVE_AMOUNT": "fare_amount < 0 OR total_amount < 0",
        "FARE_OUTLIER": "fare_amount > 1000 OR total_amount > 1500",
        "DISTANCE_INVALID": "trip_distance < 0 OR trip_distance > 200",
        "ZERO_DISTANCE_WITH_FARE": "trip_distance = 0 AND fare_amount > 0",
        "ZONE_OUT_OF_RANGE": f"NOT coalesce(pu_zone_id IN ({z}), false) OR NOT coalesce(do_zone_id IN ({z}), false)",
        "PASSENGER_OUTLIER": "passenger_count < 0 OR passenger_count > 8",
    }
    return {k: f"coalesce(({v}), false)" for k, v in f.items()}


def duckdb_dup_sql() -> str:
    key = ", ".join(DEDUP_KEY)
    return f"(row_number() OVER (PARTITION BY {key} ORDER BY _row_id) > 1)"


def polars_flags(period_start: str, period_end: str, zone_ids: list[int]) -> dict[str, pl.Expr]:
    from datetime import datetime

    ps, pe = datetime.fromisoformat(period_start), datetime.fromisoformat(period_end)
    c = pl.col
    f = {
        "NULL_REQUIRED_FIELD": c("pickup_ts").is_null() | c("dropoff_ts").is_null() | c("trip_distance").is_null()
        | c("fare_amount").is_null() | c("total_amount").is_null(),
        "PICKUP_OUT_OF_PERIOD": (c("pickup_ts") < ps) | (c("pickup_ts") >= pe),
        "DROPOFF_BEFORE_PICKUP": c("dropoff_ts") < c("pickup_ts"),
        "DURATION_TOO_LONG": (c("dropoff_ts") - c("pickup_ts")).dt.total_seconds() > 86400,
        "NEGATIVE_AMOUNT": (c("fare_amount") < 0) | (c("total_amount") < 0),
        "FARE_OUTLIER": (c("fare_amount") > 1000) | (c("total_amount") > 1500),
        "DISTANCE_INVALID": (c("trip_distance") < 0) | (c("trip_distance") > 200),
        "ZERO_DISTANCE_WITH_FARE": (c("trip_distance") == 0) & (c("fare_amount") > 0),
        "ZONE_OUT_OF_RANGE": ~c("pu_zone_id").is_in(zone_ids).fill_null(False)
        | ~c("do_zone_id").is_in(zone_ids).fill_null(False),
        "PASSENGER_OUTLIER": (c("passenger_count") < 0) | (c("passenger_count") > 8),
    }
    return {k: v.fill_null(False) for k, v in f.items()}


def polars_dup_expr() -> pl.Expr:
    return pl.int_range(pl.len()).over(DEDUP_KEY, order_by="_row_id") > 0
