"""Command line: python -m pipeline run --months 2024-01..2024-12 --engine duckdb"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from . import config as C
from .logs import log
from .stages import STAGES, SchemaDrift, ValidationError, run_month


def cmd_run(a: argparse.Namespace) -> int:
    months = C.parse_months(a.months)
    stages = a.stages.split(",") if a.stages else STAGES
    failed: list[tuple[str, str]] = []
    results = []
    t0 = time.perf_counter()
    log("run_start", engine=a.engine, months=months, stages=stages)
    for m in months:
        try:
            results.append(run_month(a.engine, m, stages, raw_dir=Path(a.raw_dir) if a.raw_dir else None))
        except SchemaDrift as e:
            log("month_rejected", level="error", month=m, reason="schema_drift", detail=str(e))
            failed.append((m, "schema_drift"))
        except FileNotFoundError as e:
            log("month_skipped", level="error", month=m, reason="missing_input", detail=str(e))
            failed.append((m, "missing_input"))
        except ValidationError as e:
            log("month_failed", level="error", month=m, reason="validation", detail=str(e))
            failed.append((m, "validation"))
        except Exception as e:   # engine errors such as an out-of-memory error: fail this month, keep the backfill going
            log("month_failed", level="error", month=m, reason="engine_error", detail=f"{type(e).__name__}: {e}")
            failed.append((m, "engine_error"))
    log("run_end", engine=a.engine, ok=[r["month"] for r in results], failed=failed,
        seconds=round(time.perf_counter() - t0, 2))
    if a.metrics_out:
        with open(a.metrics_out, "w") as f:
            json.dump({"engine": a.engine, "stages": stages, "months": months, "results": results,
                       "failed": failed}, f, indent=2)
    return 2 if failed else 0


def cmd_status(a: argparse.Namespace) -> int:
    """Show which months are present at each layer and whether the bronze copy is stale vs the raw file."""
    from .stages import part_dir, sha256

    print(f"{'month':8} {'raw':5} {'bronze':7} {'silver':7} {'gold':5}  note")
    for m in C.parse_months(a.months):
        raw = C.RAW_DIR / f"yellow_tripdata_{m}.parquet"
        meta = part_dir(C.BRONZE_DIR, m) / "_meta.json"
        note = ""
        if raw.exists() and meta.exists() and json.loads(meta.read_text())["source_sha256"] != sha256(raw):
            note = "STALE: raw file changed since bronze was built, re-run this month"
        print(f"{m:8} {'yes' if raw.exists() else 'no':5} {'yes' if meta.exists() else 'no':7} "
              f"{'yes' if any(part_dir(C.SILVER_DIR, m).glob('*.parquet')) else 'no':7} "
              f"{'yes' if any(part_dir(C.GOLD_DIR, m, 'daily_zone_metrics').glob('*.parquet')) else 'no':5}  {note}")
    return 0


def cmd_dq(a: argparse.Namespace) -> int:
    from .reports import write_dq_summary

    write_dq_summary()
    return 0


def cmd_dollars(a: argparse.Namespace) -> int:
    from .reports import write_dollars_by_rule

    write_dollars_by_rule()
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="pipeline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run stages for the given months (idempotent: replaces those partitions)")
    r.add_argument("--months", required=True, help="2024-01..2024-12 or 2024-01,2024-05")
    r.add_argument("--engine", choices=["duckdb", "polars", "polars_lazy"], default="duckdb")
    r.add_argument("--stages", help="comma list of bronze,silver,gold (default all)")
    r.add_argument("--metrics-out", help="write per-stage metrics JSON here")
    r.add_argument("--raw-dir", help="read raw files from this folder instead of data/raw (used by the drift demo)")
    r.set_defaults(fn=cmd_run)
    s = sub.add_parser("status", help="which months exist per layer")
    s.add_argument("--months", default="2024-01..2024-12")
    s.set_defaults(fn=cmd_status)
    d = sub.add_parser("dq-summary", help="roll the per-month DQ reports into results/dq/summary.md")
    d.set_defaults(fn=cmd_dq)
    m = sub.add_parser("dq-dollars", help="money in quarantine by rule vs gold revenue, into results/dq/dollars_by_rule.md")
    m.set_defaults(fn=cmd_dollars)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
