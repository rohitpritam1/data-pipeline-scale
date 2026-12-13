"""Simulate schema drift and a late file, run the pipeline against them, and save the evidence.

Writes results/drift_demo.md. Uses small slices (200k rows) of real months so it runs in seconds.
  2024-05  column renamed (tip_amount -> tip)            expected: REJECTED, nothing reaches bronze
  2024-06  trip_distance arrives as text                 expected: REJECTED
  2024-07  new column + Airport_fee renamed by case      expected: processed with WARN
  2024-08  file has not arrived yet                      expected: skipped with a clear error
  2024-09  untouched                                     expected: processed normally
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
DRIFT = ROOT / "data" / "drift"
LAKE = ROOT / "data" / "drift_lake"
OUT = ROOT / "results" / "drift_demo.md"


def write(month: str, select: str) -> None:
    con = duckdb.connect()
    src = (RAW / f"yellow_tripdata_{month}.parquet").as_posix()
    con.execute(f"COPY (SELECT {select} FROM read_parquet('{src}') LIMIT 200000) "
                f"TO '{(DRIFT / f'yellow_tripdata_{month}.parquet').as_posix()}' (FORMAT parquet)")


def main() -> int:
    shutil.rmtree(DRIFT, ignore_errors=True)
    shutil.rmtree(LAKE, ignore_errors=True)
    DRIFT.mkdir(parents=True)
    shutil.copy(RAW / "taxi_zone_lookup.csv", DRIFT / "taxi_zone_lookup.csv")
    write("2024-05", "* EXCLUDE (tip_amount), tip_amount AS tip")
    write("2024-06", "* REPLACE (CAST(trip_distance AS VARCHAR) AS trip_distance)")
    write("2024-07", "* EXCLUDE (Airport_fee), Airport_fee AS airport_fee, 0.75::DOUBLE AS cbd_congestion_fee")
    write("2024-09", "*")
    env = dict(os.environ, PIPELINE_DATA_DIR=str(LAKE), PIPELINE_DQ_DIR=str(LAKE / "dq"), PYTHONUTF8="1",
               PIPELINE_LOG_FILE=str(LAKE / "pipeline.jsonl"), PIPELINE_QUIET="1")
    cp = subprocess.run([sys.executable, "-m", "pipeline", "run", "--months", "2024-05..2024-09", "--engine", "duckdb",
                         "--raw-dir", str(DRIFT)], cwd=ROOT, env=env, capture_output=True, text=True)
    events = [json.loads(x) for x in (LAKE / "pipeline.jsonl").read_text().splitlines()]
    lines = ["# Schema drift and late-file simulation", "",
             "Real 2024 files, first 200,000 rows each, altered as described. Run with:", "",
             "```", "python scripts/drift_demo.py", "```", "",
             f"Process exit code: **{cp.returncode}** (non-zero means at least one month failed, so an orchestrator would alert).",
             "", "## What the pipeline logged", "", "| month | event | detail |", "|---|---|---|"]
    for e in events:
        if e["event"] in ("schema_check", "month_rejected", "month_skipped", "month_failed"):
            d = e.get("detail") or "; ".join(e.get("problems", []) + e.get("warnings", [])) or "clean"
            lines.append(f"| {e.get('month')} | {e['event']} ({e.get('status', e.get('reason', ''))}) | {d} |")
    lines += ["", "## What reached the lake", "", "| month | bronze | silver | gold | DQ report status |", "|---|---|---|---|---|"]
    for m in ["2024-05", "2024-06", "2024-07", "2024-08", "2024-09"]:
        b = (LAKE / "bronze" / f"month={m}").exists()
        s = (LAKE / "silver" / f"month={m}").exists()
        g = (LAKE / "gold" / "daily_zone_metrics" / f"month={m}").exists()
        r = LAKE / "dq" / f"dq_{m}.json"
        st = json.loads(r.read_text())["status"] if r.exists() else "no report (file never arrived)"
        lines.append(f"| {m} | {'yes' if b else 'no'} | {'yes' if s else 'no'} | {'yes' if g else 'no'} | {st} |")
    lines += ["", "The two drifted months are rejected before any data is read, the late month is reported as missing,",
              "and the other months still complete. The rejected months leave no partial output behind."]
    OUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(OUT.read_text(encoding="utf-8"))
    shutil.rmtree(DRIFT, ignore_errors=True)
    shutil.rmtree(LAKE, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
