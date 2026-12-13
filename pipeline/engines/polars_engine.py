"""Polars implementation of the three stages (same outputs as the DuckDB engine)."""
from __future__ import annotations

from pathlib import Path

import polars as pl

from .. import rules
from ..schema import FLOAT_COLS, INT_COLS
from ..tables import MONEY, MONEY_CENTS

NAME = "polars"
PQ = dict(compression="zstd", row_group_size=500_000)


def bronze(src: Path, mapping: dict[str, str | None], out: Path, tmp_dir: Path) -> dict:
    lf = pl.scan_parquet(src, row_index_name="_row_id")
    cols = [pl.col("_row_id").cast(pl.Int64), pl.lit(src.name).alias("_source_file")]
    for canon in ["pickup_ts", "dropoff_ts", "store_and_fwd_flag"]:
        cols.append(pl.col(mapping[canon]).alias(canon))
    for canon in INT_COLS:
        cols.append(pl.col(mapping[canon]).cast(pl.Int64).alias(canon))
    for canon in FLOAT_COLS:
        m = mapping.get(canon)
        cols.append(pl.col(m).cast(pl.Float64).alias(canon) if m else pl.lit(None, dtype=pl.Float64).alias(canon))
    lf.select(cols).sink_parquet(out, **PQ)
    return {"rows_out": pl.scan_parquet(out).select(pl.len()).collect().item()}


def silver(bronze_files: list[Path], period_start: str, period_end: str, zone_ids: list[int],
           silver_out: Path, quar_out: Path, tmp_dir: Path) -> dict:
    flags = rules.polars_flags(period_start, period_end, zone_ids)
    lf = pl.scan_parquet(bronze_files)
    lf = lf.with_columns([e.alias(f"f_{c}") for c, e in flags.items()])
    lf = lf.with_columns(rules.polars_dup_expr().alias("f_DUPLICATE"))
    df = lf.collect()
    fl = [pl.col(f"f_{c}") for c in rules.CODES]
    bad = pl.any_horizontal(fl)
    primary = pl.coalesce([pl.when(pl.col(f"f_{c}")).then(pl.lit(c)) for c in rules.CODES])
    allr = pl.concat_str([pl.when(pl.col(f"f_{c}")).then(pl.lit(c)) for c in rules.CODES],
                         separator="|", ignore_nulls=True)
    cents = [pl.col(src).mul(100).round(0, mode="half_away_from_zero").cast(pl.Int64).alias(dst)
             for dst, src in zip(MONEY_CENTS, MONEY)]
    good = df.filter(~bad)
    s = good.select([
        pl.col("_row_id"), pl.col("vendor_id").cast(pl.Int32), pl.col("pickup_ts"), pl.col("dropoff_ts"),
        pl.col("passenger_count").cast(pl.Int16), pl.col("trip_distance"), pl.col("ratecode_id").cast(pl.Int32),
        pl.col("store_and_fwd_flag"), pl.col("pu_zone_id").cast(pl.Int16), pl.col("do_zone_id").cast(pl.Int16),
        pl.col("payment_type").cast(pl.Int32), *cents,
        (pl.col("dropoff_ts") - pl.col("pickup_ts")).dt.total_seconds().cast(pl.Int32).alias("duration_sec"),
        pl.col("pickup_ts").dt.date().alias("pickup_date"),
        pl.col("pickup_ts").dt.hour().cast(pl.Int16).alias("pickup_hour"),
    ])
    s.write_parquet(silver_out, **PQ)
    n_s = s.height
    del s, good
    bcols = ["_row_id", "_source_file", "pickup_ts", "dropoff_ts", "store_and_fwd_flag", *INT_COLS, *FLOAT_COLS]
    q = df.filter(bad).select(*bcols, primary.alias("reason_primary"), allr.alias("reasons"))
    q.write_parquet(quar_out, **PQ)
    return {"rows_in": df.height, "rows_silver": n_s, "rows_quarantine": q.height}


def gold(silver_files: list[Path], zones_csv: Path, daily_out: Path, hourly_out: Path, tmp_dir: Path) -> dict:
    z = pl.read_csv(zones_csv).select(
        pl.col("LocationID").cast(pl.Int32).alias("location_id"), pl.col("Borough").alias("borough"),
        pl.col("Zone").alias("zone")).lazy()
    s = pl.scan_parquet(silver_files).with_columns(
        pl.col("trip_distance").mul(100).round(0, mode="half_away_from_zero").cast(pl.Int64).alias("dist_c"),
        pl.col("pu_zone_id").cast(pl.Int32).alias("pu_zone_i"),
    ).join(z, left_on="pu_zone_i", right_on="location_id", how="inner")

    def q(p: float) -> pl.Expr:
        idx = (pl.len().cast(pl.Float64) * p).ceil().cast(pl.Int64) - 1
        return pl.col("duration_sec").sort().gather(idx).first().cast(pl.Float64) / 60.0

    daily = (s.group_by("pickup_date", "pu_zone_i", "borough", "zone").agg(
        pl.len().cast(pl.Int64).alias("trips"),
        (pl.col("total_cents").sum() / 100.0).alias("revenue_usd"),
        (pl.col("fare_cents").filter(pl.col("dist_c") > 0).sum().cast(pl.Float64)
         / pl.col("dist_c").filter(pl.col("dist_c") > 0).sum().cast(pl.Float64)).alias("avg_fare_per_mile"),
        (pl.col("tip_cents").filter(pl.col("payment_type") == 1).sum().cast(pl.Float64)
         / pl.col("fare_cents").filter(pl.col("payment_type") == 1).sum().cast(pl.Float64)).alias("tip_rate"),
        q(0.5).alias("p50_duration_min"), q(0.9).alias("p90_duration_min"),
    ).rename({"pu_zone_i": "pu_zone_id"}).sort("pickup_date", "pu_zone_id").collect())
    # division by zero must give NULL (as NULLIF does in SQL), not inf/NaN
    daily = daily.with_columns([pl.when(pl.col(c).is_finite()).then(pl.col(c)).alias(c)
                                for c in ["avg_fare_per_mile", "tip_rate"]])
    daily.select("pickup_date", "pu_zone_id", "borough", "zone", "trips", "revenue_usd", "avg_fare_per_mile",
                 "tip_rate", "p50_duration_min", "p90_duration_min").write_parquet(daily_out, **PQ)
    hourly = (s.group_by("pickup_date", "pickup_hour", "borough").agg(
        pl.len().cast(pl.Int64).alias("trips"),
        (pl.col("total_cents").sum() / 100.0).alias("revenue_usd"),
        (pl.col("dist_c").sum().cast(pl.Float64) / 100.0 / pl.len().cast(pl.Float64)).alias("avg_trip_distance_mi"),
        (pl.col("duration_sec").sum().cast(pl.Float64) / 60.0 / pl.len().cast(pl.Float64)).alias("avg_duration_min"),
    ).with_columns(pl.col("pickup_hour").cast(pl.Int32)).sort("pickup_date", "pickup_hour", "borough").collect())
    hourly.write_parquet(hourly_out, **PQ)
    return {"rows_in": int(s.select(pl.len()).collect().item()), "rows_daily": daily.height,
            "rows_hourly": hourly.height}
