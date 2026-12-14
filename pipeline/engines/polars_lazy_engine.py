"""Polars implementation that stays lazy end to end (streaming engine for the silver stage).

The original `polars_engine` collects the whole silver input into memory before it filters. That is a choice of
this code, not a limit of Polars. This module keeps the same bronze and gold code and replaces the silver stage with
two streaming sinks that share one scan: good rows go to `silver`, failing rows go to `quarantine`.
Outputs are identical to the other engines (tests/test_pipeline.py::test_engines_agree).
"""
from __future__ import annotations

from pathlib import Path

import polars as pl

from .. import rules
from ..schema import FLOAT_COLS, INT_COLS
from ..tables import MONEY, MONEY_CENTS
from .polars_engine import PQ, bronze, gold  # noqa: F401  (same bronze and gold stages)

NAME = "polars_lazy"


def _duplicate_idx(lf: pl.LazyFrame) -> pl.Series:
    """Scan positions of rows whose dedup key was already seen earlier (the same rule as the window in rules.py).
    Step 1 streams a 64-bit hash of the key and keeps only hashes that occur more than once. Equal keys always have
    equal hashes, so a row with a unique hash is never a duplicate. Step 2 runs the exact window on those few rows
    only, so a hash collision cannot flag a row wrongly. The full-width window never sees the whole input."""
    h = pl.struct(rules.DEDUP_KEY).hash()
    cand = (lf.select(h.alias("h")).group_by("h").agg(pl.len().alias("n")).filter(pl.col("n") > 1).select("h")
            .collect(engine="streaming"))["h"]
    if cand.len() == 0:
        return pl.Series("_idx", [], dtype=pl.UInt32)
    sub = lf.filter(h.is_in(cand.implode())).with_columns(
        (pl.int_range(pl.len()).over(rules.DEDUP_KEY, order_by="_idx") > 0).alias("d"))
    return sub.filter(pl.col("d")).select("_idx").collect(engine="streaming")["_idx"]


def silver(bronze_files: list[Path], period_start: str, period_end: str, zone_ids: list[int],
           silver_out: Path, quar_out: Path, tmp_dir: Path) -> dict:
    flags = rules.polars_flags(period_start, period_end, zone_ids)
    lf = pl.scan_parquet(bronze_files, row_index_name="_idx")
    dup_idx = _duplicate_idx(lf)
    lf = lf.with_columns([e.alias(f"f_{c}") for c, e in flags.items()])
    lf = lf.with_columns(pl.col("_idx").is_in(dup_idx.implode()).alias("f_DUPLICATE"))
    fl = [pl.col(f"f_{c}") for c in rules.CODES]
    bad = pl.any_horizontal(fl)
    primary = pl.coalesce([pl.when(pl.col(f"f_{c}")).then(pl.lit(c)) for c in rules.CODES])
    allr = pl.concat_str([pl.when(pl.col(f"f_{c}")).then(pl.lit(c)) for c in rules.CODES],
                         separator="|", ignore_nulls=True)
    cents = [pl.col(src).mul(100).round(0, mode="half_away_from_zero").cast(pl.Int64).alias(dst)
             for dst, src in zip(MONEY_CENTS, MONEY)]
    good = lf.filter(~bad).select([
        pl.col("_row_id"), pl.col("vendor_id").cast(pl.Int32), pl.col("pickup_ts"), pl.col("dropoff_ts"),
        pl.col("passenger_count").cast(pl.Int16), pl.col("trip_distance"), pl.col("ratecode_id").cast(pl.Int32),
        pl.col("store_and_fwd_flag"), pl.col("pu_zone_id").cast(pl.Int16), pl.col("do_zone_id").cast(pl.Int16),
        pl.col("payment_type").cast(pl.Int32), *cents,
        (pl.col("dropoff_ts") - pl.col("pickup_ts")).dt.total_seconds().cast(pl.Int32).alias("duration_sec"),
        pl.col("pickup_ts").dt.date().alias("pickup_date"),
        pl.col("pickup_ts").dt.hour().cast(pl.Int16).alias("pickup_hour"),
    ])
    bcols = ["_row_id", "_source_file", "pickup_ts", "dropoff_ts", "store_and_fwd_flag", *INT_COLS, *FLOAT_COLS]
    quar = lf.filter(bad).select(*bcols, primary.alias("reason_primary"), allr.alias("reasons"))
    # Two separate streaming sinks. Running them in one collect_all makes Polars share (cache) the flagged frame,
    # which holds the whole input in memory and defeats the point. Scanning twice costs a little time, not memory.
    good.sink_parquet(silver_out, engine="streaming", **PQ)
    quar.sink_parquet(quar_out, engine="streaming", **PQ)
    n_s = pl.scan_parquet(silver_out).select(pl.len()).collect().item()
    n_q = pl.scan_parquet(quar_out).select(pl.len()).collect().item()
    n_in = pl.scan_parquet(bronze_files).select(pl.len()).collect().item()   # counted from the input, not the outputs
    return {"rows_in": n_in, "rows_silver": n_s, "rows_quarantine": n_q}
