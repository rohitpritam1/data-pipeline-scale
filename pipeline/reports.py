"""Roll per-month DQ JSON files into one markdown + csv summary, and size the money in quarantine."""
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


def write_dollars_by_rule() -> dict:
    """What the quarantine does to the money. For each rule (first failing reason), the rows and the sum of
    total_amount of the quarantined rows, set against the revenue that reaches gold. Reads the lake on disk."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    files = sorted(C.QUAR_DIR.glob("month=*/*.parquet"))
    if not files:
        raise SystemExit("no quarantine files found, run the pipeline first")
    t = pa.concat_tables([pq.read_table(f, columns=["reason_primary", "total_amount", "fare_amount"]) for f in files])
    g = t.group_by("reason_primary").aggregate([("total_amount", "sum"), ("fare_amount", "sum"), ([], "count_all")])
    by = {r["reason_primary"]: r for r in g.to_pylist()}
    gold = pa.concat_tables([pq.read_table(f, columns=["revenue_usd"]) for f in sorted(
        C.GOLD_DIR.glob("daily_zone_metrics/month=*/*.parquet"))])
    gold_rev = pc.sum(gold["revenue_usd"]).as_py()
    rows = []
    for code in rules.CODES:
        r = by.get(code)
        if not r:
            continue
        rows.append({"code": code, "rows": r["count_all"], "total_amount_usd": round(r["total_amount_sum"] or 0.0, 2),
                     "fare_amount_usd": round(r["fare_amount_sum"] or 0.0, 2)})
    neg = next((x["total_amount_usd"] for x in rows if x["code"] == "NEGATIVE_AMOUNT"), 0.0)
    out = {"gold_revenue_usd": round(gold_rev, 2), "by_first_reason": rows,
           "negative_amount_share_of_gold_revenue": round(neg / gold_rev, 6)}
    L = ["# Money in quarantine, by first failing rule (total_amount of the quarantined rows)", "",
         f"Revenue in gold for the same months (sum of revenue_usd, daily table): ${gold_rev:,.2f}", "",
         "| rule | rows | sum of total_amount | share of gold revenue |", "|---|---:|---:|---:|"]
    L += [f"| {x['code']} | {x['rows']:,} | {'-' if x['total_amount_usd'] < 0 else ''}${abs(x['total_amount_usd']):,.2f} | {x['total_amount_usd'] / gold_rev:+.3%} |" for x in rows]
    zd = next((x["total_amount_usd"] for x in rows if x["code"] == "ZERO_DISTANCE_WITH_FARE"), 0.0)
    out["zero_distance_with_fare_share_of_gold_revenue"] = round(zd / gold_rev, 6)
    L += ["", f"ZERO_DISTANCE_WITH_FARE rows carry ${zd:,.0f} that never reaches gold ({zd / gold_rev:.2%} of gold revenue). "
          "Whether those fares were collected on cancelled trips or are a missing distance is a question for the owner "
          "of the rule.", "", "NEGATIVE_AMOUNT rows carry negative totals. If each one reverses a trip that is kept in silver, gold revenue is "
          f"overstated by about ${-neg:,.0f} ({-neg / gold_rev:.2%} of gold revenue). The data cannot say whether the "
          "matching positive trips are in the file, so treat this as an upper bound on that effect, to be confirmed by the "
          "owner of the quarantine rules.", ""]
    (C.DQ_DIR / "dollars_by_rule.json").write_text(json.dumps(out, indent=2))
    (C.DQ_DIR / "dollars_by_rule.md").write_text("\n".join(L), encoding="utf-8")
    return out
