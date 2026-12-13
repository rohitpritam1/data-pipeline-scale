"""Roll per-month DQ JSON files into one markdown + csv summary."""
from __future__ import annotations

import csv
import json

from . import config as C
from . import rules


def write_dq_summary() -> None:
    reps = [json.loads(p.read_text()) for p in sorted(C.DQ_DIR.glob("dq_*.json"))]
    reps = [r for r in reps if r.get("status") == "ok"]
    codes = rules.CODES
    with open(C.DQ_DIR / "summary.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["month", "rows_in", "rows_silver", "rows_quarantined", "quarantine_rate"]
                   + [f"first_{c}" for c in codes] + [f"any_{c}" for c in codes])
        for r in reps:
            by = {x["code"]: x for x in r["rules"]}
            w.writerow([r["month"], r["rows_in"], r["rows_silver"], r["rows_quarantined"], r["quarantine_rate"]]
                       + [by[c]["rows_first_reason"] for c in codes] + [by[c]["rows_failing"] for c in codes])
    lines = ["# Data quality summary (first-failing-rule counts; each quarantined row counted once)", "",
             "| month | rows in | silver | quarantined | rate |", "|---|---:|---:|---:|---:|"]
    for r in reps:
        lines.append(f"| {r['month']} | {r['rows_in']:,} | {r['rows_silver']:,} | {r['rows_quarantined']:,} "
                     f"| {r['quarantine_rate']:.2%} |")
    tot = {c: sum({x['code']: x for x in r['rules']}[c]['rows_first_reason'] for r in reps) for c in codes}
    anyt = {c: sum({x['code']: x for x in r['rules']}[c]['rows_failing'] for r in reps) for c in codes}
    lines += ["", "| rule | first reason | failing (any) |", "|---|---:|---:|"]
    lines += [f"| {c} | {tot[c]:,} | {anyt[c]:,} |" for c in codes]
    (C.DQ_DIR / "summary.md").write_text("\n".join(lines) + "\n")
