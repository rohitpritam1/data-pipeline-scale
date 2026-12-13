"""Output schemas (the contract downstream users rely on) and shared column lists."""
from __future__ import annotations

import pyarrow as pa

MONEY = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
         "total_amount", "congestion_surcharge", "airport_fee"]
MONEY_CENTS = ["fare_cents", "extra_cents", "mta_tax_cents", "tip_cents", "tolls_cents",
               "improvement_surcharge_cents", "total_cents", "congestion_surcharge_cents", "airport_fee_cents"]

BRONZE_SCHEMA = pa.schema([
    ("_row_id", pa.int64()), ("_source_file", pa.string()),
    ("pickup_ts", pa.timestamp("us")), ("dropoff_ts", pa.timestamp("us")), ("store_and_fwd_flag", pa.string()),
    *[(c, pa.int64()) for c in ["vendor_id", "passenger_count", "ratecode_id", "pu_zone_id", "do_zone_id",
                                "payment_type"]],
    *[(c, pa.float64()) for c in ["trip_distance", *MONEY]],
])

SILVER_SCHEMA = pa.schema([
    ("_row_id", pa.int64()), ("vendor_id", pa.int32()), ("pickup_ts", pa.timestamp("us")),
    ("dropoff_ts", pa.timestamp("us")), ("passenger_count", pa.int16()), ("trip_distance", pa.float64()),
    ("ratecode_id", pa.int32()), ("store_and_fwd_flag", pa.string()), ("pu_zone_id", pa.int16()),
    ("do_zone_id", pa.int16()), ("payment_type", pa.int32()),
    *[(c, pa.int64()) for c in MONEY_CENTS],
    ("duration_sec", pa.int32()), ("pickup_date", pa.date32()), ("pickup_hour", pa.int16()),
])

QUARANTINE_SCHEMA = pa.schema(list(BRONZE_SCHEMA) + [("reason_primary", pa.string()), ("reasons", pa.string())])

GOLD_DAILY_SCHEMA = pa.schema([
    ("pickup_date", pa.date32()), ("pu_zone_id", pa.int32()), ("borough", pa.string()), ("zone", pa.string()),
    ("trips", pa.int64()), ("revenue_usd", pa.float64()), ("avg_fare_per_mile", pa.float64()),
    ("tip_rate", pa.float64()), ("p50_duration_min", pa.float64()), ("p90_duration_min", pa.float64()),
])
GOLD_HOURLY_SCHEMA = pa.schema([
    ("pickup_date", pa.date32()), ("pickup_hour", pa.int32()), ("borough", pa.string()),
    ("trips", pa.int64()), ("revenue_usd", pa.float64()), ("avg_trip_distance_mi", pa.float64()),
    ("avg_duration_min", pa.float64()),
])
GOLD_SCHEMAS = {"daily_zone_metrics": GOLD_DAILY_SCHEMA, "hourly_demand": GOLD_HOURLY_SCHEMA}

# Silver column -> source bronze column and expression names, used by both engines
SILVER_MONEY_SRC = dict(zip(MONEY_CENTS, MONEY))
