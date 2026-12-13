"""Stress test: run the silver stage over ALL months as ONE partition (what a naive, unpartitioned job does).

Reads the bronze files of the main lake, writes to a scratch dir, reports time and peak memory as JSON.
A memory guard aborts the process above PIPELINE_RSS_LIMIT_MB (the PC is shared), which is recorded as a result.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import uuid
from pathlib import Path

from . import config as C
from .metrics import Measure
from .stages import get_engine, zone_ids


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", required=True)
    ap.add_argument("--months", default="2024-01..2024-12")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    months = C.parse_months(a.months)
    files = [next((C.BRONZE_DIR / f"month={m}").glob("*.parquet")) for m in months]
    y0, m0 = map(int, months[0].split("-"))
    y1, m1 = map(int, months[-1].split("-"))
    ny, nm = (y1 + 1, 1) if m1 == 12 else (y1, m1 + 1)
    scratch = Path(a.out).parent / f"_stress_{uuid.uuid4().hex[:6]}"
    scratch.mkdir(parents=True)
    eng = get_engine(a.engine)
    with Measure() as m:
        res = eng.silver(files, f"{y0:04d}-{m0:02d}-01 00:00:00", f"{ny:04d}-{nm:02d}-01 00:00:00", zone_ids(),
                         scratch / "silver.parquet", scratch / "quarantine.parquet", scratch / "spill")
    out = {"engine": a.engine, "months": len(months), "aborted": False, **res, **m.metrics.as_dict()}
    shutil.rmtree(scratch, ignore_errors=True)
    Path(a.out).write_text(json.dumps(out, indent=2))
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
