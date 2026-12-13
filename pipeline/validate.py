"""Output contract checks for gold tables (schema + invariants). Used by the pipeline and by the tests."""
from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .tables import GOLD_SCHEMAS


def _norm(schema: pa.Schema) -> list[tuple[str, str]]:
    # large_string and string are the same logical type
    return [(f.name, str(f.type).replace("large_string", "string")) for f in schema]


def schema_matches(path: Path, expected: pa.Schema) -> list[str]:
    got = _norm(pq.read_schema(path))
    exp = _norm(expected)
    return [] if got == exp else [f"schema mismatch in {path.name}: expected {exp}, got {got}"]


def validate_gold(daily: Path, hourly: Path, month: str, rows_silver: int) -> list[str]:
    """Return a list of problems (empty list = pass)."""
    problems = schema_matches(daily, GOLD_SCHEMAS["daily_zone_metrics"])
    problems += schema_matches(hourly, GOLD_SCHEMAS["hourly_demand"])
    if problems:
        return problems
    d, h = pq.read_table(daily), pq.read_table(hourly)
    if pc.sum(d["trips"]).as_py() != rows_silver:
        problems.append(f"daily trips {pc.sum(d['trips']).as_py()} != silver rows {rows_silver}")
    if pc.sum(h["trips"]).as_py() != rows_silver:
        problems.append(f"hourly trips {pc.sum(h['trips']).as_py()} != silver rows {rows_silver}")
    for name, t in (("daily", d), ("hourly", h)):
        if t["pickup_date"].null_count or t["trips"].null_count:
            problems.append(f"{name}: null keys")
        lo, hi = pc.min(t["pickup_date"]).as_py(), pc.max(t["pickup_date"]).as_py()
        if rows_silver and (lo.strftime("%Y-%m") != month or hi.strftime("%Y-%m") != month):
            problems.append(f"{name}: dates {lo}..{hi} outside {month}")
        if rows_silver and pc.min(t["trips"]).as_py() <= 0:
            problems.append(f"{name}: non-positive trip count")
    return problems
