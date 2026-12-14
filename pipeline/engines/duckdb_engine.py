"""DuckDB implementation of the three stages."""
from __future__ import annotations

import contextlib
import functools
from pathlib import Path

import duckdb

from .. import rules
from ..config import DUCKDB_MEMORY_LIMIT, THREADS
from ..schema import FLOAT_COLS, INT_COLS
from ..tables import MONEY, MONEY_CENTS

NAME = "duckdb"
COPY_OPTS = "FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000"


def _con(tmp_dir: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    tmp_dir.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET threads={THREADS}")
    con.execute(f"SET memory_limit='{DUCKDB_MEMORY_LIMIT}'")
    con.execute(f"SET temp_directory='{tmp_dir.as_posix()}'")
    return con


def _closed(fn):
    """Give the stage function its own connection and always close it, so a long multi-month run does not keep
    one connection (and its buffer cache) alive per stage."""
    @functools.wraps(fn)
    def wrapper(*args, **kw):
        tmp_dir = args[-1]
        with contextlib.closing(_con(tmp_dir)) as con:
            return fn(con, *args, **kw)
    return wrapper


def _lst(paths: list[Path]) -> str:
    return "[" + ", ".join("'" + p.as_posix() + "'" for p in paths) + "]"


@_closed
def bronze(con, src: Path, mapping: dict[str, str | None], out: Path, tmp_dir: Path) -> dict:
    sel = ["file_row_number::BIGINT AS _row_id", f"'{src.name}' AS _source_file"]
    for canon in ["pickup_ts", "dropoff_ts", "store_and_fwd_flag"]:
        sel.append(f'"{mapping[canon]}" AS {canon}')
    for canon in INT_COLS:
        sel.append(f'CAST("{mapping[canon]}" AS BIGINT) AS {canon}')
    for canon in FLOAT_COLS:
        m = mapping.get(canon)
        sel.append(f'CAST("{m}" AS DOUBLE) AS {canon}' if m else f"CAST(NULL AS DOUBLE) AS {canon}")
    con.execute(f"COPY (SELECT {', '.join(sel)} FROM read_parquet('{src.as_posix()}', file_row_number=true)) "
                f"TO '{out.as_posix()}' ({COPY_OPTS})")
    rows = con.execute(f"SELECT count(*) FROM read_parquet('{out.as_posix()}')").fetchone()[0]
    return {"rows_out": rows}


@_closed
def silver(con, bronze_files: list[Path], period_start: str, period_end: str, zone_ids: list[int],
           silver_out: Path, quar_out: Path, tmp_dir: Path) -> dict:
    flags = rules.duckdb_flags(period_start, period_end, zone_ids)
    flag_cols = ", ".join(f"{sql} AS f_{code}" for code, sql in flags.items())
    con.execute(f"CREATE TEMP TABLE flagged AS SELECT *, {flag_cols}, {rules.duckdb_dup_sql()} AS f_DUPLICATE "
                f"FROM read_parquet({_lst(bronze_files)})")
    primary = "coalesce(" + ", ".join(f"CASE WHEN f_{c} THEN '{c}' END" for c in rules.CODES) + ")"
    allr = "concat_ws('|', " + ", ".join(f"CASE WHEN f_{c} THEN '{c}' END" for c in rules.CODES) + ")"
    cents = ", ".join(f"CAST(round({src} * 100) AS BIGINT) AS {dst}" for dst, src in zip(MONEY_CENTS, MONEY))
    silver_sel = (
        "_row_id, CAST(vendor_id AS INTEGER) AS vendor_id, pickup_ts, dropoff_ts, "
        "CAST(passenger_count AS SMALLINT) AS passenger_count, trip_distance, "
        "CAST(ratecode_id AS INTEGER) AS ratecode_id, store_and_fwd_flag, "
        "CAST(pu_zone_id AS SMALLINT) AS pu_zone_id, CAST(do_zone_id AS SMALLINT) AS do_zone_id, "
        f"CAST(payment_type AS INTEGER) AS payment_type, {cents}, "
        "CAST(date_diff('second', pickup_ts, dropoff_ts) AS INTEGER) AS duration_sec, "
        "CAST(pickup_ts AS DATE) AS pickup_date, CAST(hour(pickup_ts) AS SMALLINT) AS pickup_hour"
    )
    good = " AND ".join(f"NOT f_{c}" for c in rules.CODES)
    con.execute(f"COPY (SELECT {silver_sel} FROM flagged WHERE {good} ORDER BY _row_id) "
                f"TO '{silver_out.as_posix()}' ({COPY_OPTS})")
    bcols = "_row_id, _source_file, pickup_ts, dropoff_ts, store_and_fwd_flag, " + ", ".join(
        INT_COLS + FLOAT_COLS)
    con.execute(f"COPY (SELECT {bcols}, {primary} AS reason_primary, {allr} AS reasons FROM flagged "
                f"WHERE NOT ({good}) ORDER BY _row_id) TO '{quar_out.as_posix()}' ({COPY_OPTS})")
    n_in = con.execute("SELECT count(*) FROM flagged").fetchone()[0]
    n_s = con.execute(f"SELECT count(*) FROM read_parquet('{silver_out.as_posix()}')").fetchone()[0]
    n_q = con.execute(f"SELECT count(*) FROM read_parquet('{quar_out.as_posix()}')").fetchone()[0]
    return {"rows_in": n_in, "rows_silver": n_s, "rows_quarantine": n_q}


@_closed
def gold(con, silver_files: list[Path], zones_csv: Path, daily_out: Path, hourly_out: Path, tmp_dir: Path) -> dict:
    con.execute(f"CREATE TEMP VIEW s AS SELECT * FROM read_parquet({_lst(silver_files)})")
    con.execute(f"CREATE TEMP TABLE z AS SELECT CAST(LocationID AS INTEGER) AS location_id, Borough AS borough, "
                f"Zone AS zone FROM read_csv('{zones_csv.as_posix()}', header=true)")
    dist = "CAST(round(s.trip_distance * 100) AS BIGINT)"
    daily = f"""
        SELECT s.pickup_date, CAST(s.pu_zone_id AS INTEGER) AS pu_zone_id, z.borough, z.zone,
               count(*) AS trips,
               CAST(sum(s.total_cents) AS DOUBLE) / CAST(100 AS DOUBLE) AS revenue_usd,
               CAST(sum(CASE WHEN {dist} > 0 THEN s.fare_cents END) AS DOUBLE)
                   / NULLIF(CAST(sum(CASE WHEN {dist} > 0 THEN {dist} END) AS DOUBLE), 0) AS avg_fare_per_mile,
               CAST(sum(CASE WHEN s.payment_type = 1 THEN s.tip_cents END) AS DOUBLE)
                   / NULLIF(CAST(sum(CASE WHEN s.payment_type = 1 THEN s.fare_cents END) AS DOUBLE), 0) AS tip_rate,
               CAST(quantile_disc(s.duration_sec, 0.5) AS DOUBLE) / CAST(60 AS DOUBLE) AS p50_duration_min,
               CAST(quantile_disc(s.duration_sec, 0.9) AS DOUBLE) / CAST(60 AS DOUBLE) AS p90_duration_min
        FROM s JOIN z ON s.pu_zone_id = z.location_id
        GROUP BY s.pickup_date, s.pu_zone_id, z.borough, z.zone
        ORDER BY s.pickup_date, s.pu_zone_id"""
    hourly = f"""
        SELECT s.pickup_date, CAST(s.pickup_hour AS INTEGER) AS pickup_hour, z.borough,
               count(*) AS trips, CAST(sum(s.total_cents) AS DOUBLE) / CAST(100 AS DOUBLE) AS revenue_usd,
               CAST(sum({dist}) AS DOUBLE) / CAST(100 AS DOUBLE) / CAST(count(*) AS DOUBLE) AS avg_trip_distance_mi,
               CAST(sum(s.duration_sec) AS DOUBLE) / CAST(60 AS DOUBLE) / CAST(count(*) AS DOUBLE) AS avg_duration_min
        FROM s JOIN z ON s.pu_zone_id = z.location_id
        GROUP BY s.pickup_date, s.pickup_hour, z.borough
        ORDER BY s.pickup_date, s.pickup_hour, z.borough"""
    con.execute(f"COPY ({daily}) TO '{daily_out.as_posix()}' ({COPY_OPTS})")
    con.execute(f"COPY ({hourly}) TO '{hourly_out.as_posix()}' ({COPY_OPTS})")
    n_d = con.execute(f"SELECT count(*) FROM read_parquet('{daily_out.as_posix()}')").fetchone()[0]
    n_h = con.execute(f"SELECT count(*) FROM read_parquet('{hourly_out.as_posix()}')").fetchone()[0]
    n_s = con.execute("SELECT count(*) FROM s").fetchone()[0]
    return {"rows_in": n_s, "rows_daily": n_d, "rows_hourly": n_h}
