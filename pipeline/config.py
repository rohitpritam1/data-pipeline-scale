"""Paths and small helpers shared by all modules."""
from __future__ import annotations

import re
from pathlib import Path

import os

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"          # raw downloads are shared by every run
RESULTS = ROOT / "results"
# PIPELINE_DATA_DIR relocates the bronze/silver/quarantine/gold layers (used by tests and the benchmark
# so they never touch the main lake).
DATA = Path(os.environ.get("PIPELINE_DATA_DIR", ROOT / "data" / "lake"))
BRONZE_DIR = DATA / "bronze"
SILVER_DIR = DATA / "silver"
QUAR_DIR = DATA / "quarantine"
GOLD_DIR = DATA / "gold"
DQ_DIR = Path(os.environ.get("PIPELINE_DQ_DIR", RESULTS / "dq"))
ZONES_CSV = RAW_DIR / "taxi_zone_lookup.csv"

# Engine settings. Both engines get the same thread count so the comparison is fair.
THREADS = int(os.environ.get("PIPELINE_THREADS", "4"))
DUCKDB_MEMORY_LIMIT = os.environ.get("PIPELINE_DUCKDB_MEMORY", "3GB")


def parse_months(spec: str) -> list[str]:
    """'2024-01..2024-03' or '2024-01,2024-05' -> list of YYYY-MM."""
    out: list[str] = []
    for part in spec.split(","):
        part = part.strip()
        if ".." in part:
            a, b = part.split("..")
            ya, ma = map(int, a.split("-"))
            yb, mb = map(int, b.split("-"))
            y, m = ya, ma
            while (y, m) <= (yb, mb):
                out.append(f"{y:04d}-{m:02d}")
                m += 1
                if m == 13:
                    y, m = y + 1, 1
        else:
            if not re.fullmatch(r"\d{4}-\d{2}", part):
                raise ValueError(f"bad month {part!r}")
            out.append(part)
    return out
