"""Cost estimate and 10x projection. Inputs: a benchmark summary (measured) and results/pricing/prices.json (list prices).
Everything this module outputs is an ESTIMATE built from stated assumptions. Nothing here is measured on a cloud.

  python -m pipeline.costmodel --bench results/bench/<ts> --stress results/bench/stress-<ts> \
      [--lazy-bench results/bench/<ts> --lazy-stress results/bench/stress-<ts>]

Rev 2 writes results/cost_model_rev2.{json,md}. The first version (results/cost_model.md) is kept as it was.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from . import config as C
from .charts import load_summary, totals

# ---- assumptions (all editable, all printed in the output) ----
ASSUME = {
    "vm_runtime_multiplier": {"low": 1.0, "mid": 1.5, "high": 2.5,
                              "why": "a cloud vCPU is one hyperthread; this PC runs 4 threads on fast desktop cores"},
    "vm_startup_seconds": 120, "vm_startup_why": "boot, install dependencies, pull code (billed)",
    "serverless_runtime_multiplier": {"low": 0.5, "mid": 1.0, "high": 2.0,
                                      "why": "2X-Small is a small cluster; SQL engine similar to a laptop engine. Unknown, so a wide range"},
    "serverless_idle_tail_seconds": 60,
    "serverless_idle_why": "assumed auto-stop tail after the last query. The auto-stop time is a setting chosen by the owner of the warehouse and I did not verify the product default, so the tables also show 300 s and 600 s",
    "serverless_idle_sweep_seconds": [60, 300, 600],
    "engineer_hour_usd": 50, "engineer_hour_why": "ASSUMPTION for scale only, replace with your own rate. It is not a measured or sourced figure",
    "spark_nodes": 3, "spark_nodes_why": "1 primary + 2 core, m8g.xlarge each, 12 vCPU in total",
    "spark_runtime_multiplier": {"low": 0.7, "mid": 1.5, "high": 3.0,
                                 "why": "12 vCPU against our 4 threads, but Spark pays shuffle and JVM overhead at this size"},
    "spark_startup_seconds": 600, "spark_startup_why": "cluster provisioning and bootstrap, billed, assumed 10 minutes for a transient cluster",
    "bq_bytes_per_row_logical": 147, "bq_why": "sum of standard BigQuery column widths for the 19 business columns (2 timestamps 8 B, 6 ints 8 B, 10 floats 8 B, 1 short string about 3 B)",
}


def fit(xs: list[float], ys: list[float]) -> tuple[float, float, float]:
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    a = my - b * mx
    ss_res = sum((y - (a + b * x)) ** 2 for x, y in zip(xs, ys))
    ss_tot = sum((y - my) ** 2 for y in ys)
    return a, b, 1 - ss_res / ss_tot


def scenarios_month(mo_sec: float, ec2: float, emr: float, dbu_h: float, dbu: float) -> dict:
    """Highest-multiplier cases only matter here, but return all three for a) and c)."""
    a = [{"usd": max(60, ASSUME["vm_startup_seconds"] + mo_sec * ASSUME["vm_runtime_multiplier"][k]) / 3600 * ec2}
         for k in ("low", "mid", "high")]
    c = [{"usd": max(60, ASSUME["spark_startup_seconds"] + mo_sec * ASSUME["spark_runtime_multiplier"][k]) / 3600
          * ASSUME["spark_nodes"] * (ec2 + emr)} for k in ("low", "mid", "high")]
    return {"a": a, "c": c}


def serverless_usd(job_seconds: float, mult: float, idle: float, dbu_h: float, dbu: float) -> tuple[float, float]:
    sec = max(60, idle + job_seconds * mult)
    return sec, sec / 3600 * dbu_h * dbu


def usd(x: float) -> str:
    return f"${x:,.4f}" if x < 1 else f"${x:,.2f}"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bench", required=True)
    ap.add_argument("--stress", required=True)
    ap.add_argument("--lazy-bench", help="benchmark folder of the lazy Polars engine (optional)")
    ap.add_argument("--lazy-stress", help="stress folder of the lazy Polars engine (optional)")
    a = ap.parse_args()
    rows = load_summary(Path(a.bench))
    if a.lazy_bench:
        rows += load_summary(Path(a.lazy_bench))
    t = totals(rows)
    price = json.loads((C.RESULTS / "pricing" / "prices.json").read_text())
    stress = {e: json.loads((Path(a.stress) / f"stress_{e}.json").read_text()) for e in ("duckdb", "polars")}
    engines = ["duckdb", "polars"]
    if a.lazy_stress:
        stress["polars_lazy"] = json.loads((Path(a.lazy_stress) / "stress_polars_lazy.json").read_text())
        engines.append("polars_lazy")
    out: dict = {"label": "ESTIMATE. Not measured. Built from list prices and the assumptions below.",
                 "prices_looked_up_on": price["looked_up_on"], "assumptions": ASSUME, "measured_inputs": {}}

    meas = {}
    for eng in engines:
        xs = [t[(eng, n)]["rows"] / 1e6 for n in (1, 3, 6, 12)]
        ys = [t[(eng, n)]["sec"] for n in (1, 3, 6, 12)]
        ia, ib, r2 = fit(xs, ys)
        meas[eng] = {"rows_m": xs, "seconds": ys, "intercept_s": ia, "slope_s_per_m_rows": ib, "r2": r2,
                     "t12": ys[-1], "t1": ys[0], "rows12": xs[-1] * 1e6,
                     "rows_per_second_at_12": xs[-1] * 1e6 / ys[-1],
                     "peak_mb_partitioned": max(r["median_peak_rss_mb"] for r in rows if r["engine"] == eng and r["months"] == 12)}
    out["measured_inputs"] = meas

    ec2 = price["ec2_m8g_xlarge_usd_per_hour"]["value"]
    emr = price["emr_m8g_xlarge_uplift_usd_per_hour"]["value"]
    dbu = price["databricks_sql_serverless_usd_per_dbu"]["value"]
    dbu_h = price["databricks_sql_serverless_dbu_per_hour"]["2X-Small"]
    s3 = price["s3_standard_usd_per_gb_month"]["value"]
    base = meas["duckdb"]

    def scenarios(scale: float, label: str) -> list[dict]:
        """scale = multiplier on the 12-month job (1 = the measured year, 10 = ten times the data)."""
        res = []
        t_job = (base["intercept_s"] + base["slope_s_per_m_rows"] * base["rows12"] / 1e6 * scale) if scale != 1 else base["t12"]
        for k in ("low", "mid", "high"):
            m = ASSUME["vm_runtime_multiplier"][k]
            sec = max(60, ASSUME["vm_startup_seconds"] + t_job * m)
            res.append({"scenario": "a) single VM, DuckDB (m8g.xlarge, 4 vCPU 16 GiB)", "case": k, "billed_seconds": round(sec),
                        "usd": sec / 3600 * ec2})
        for k in ("low", "mid", "high"):
            m = ASSUME["serverless_runtime_multiplier"][k]
            sec = max(60, ASSUME["serverless_idle_tail_seconds"] + t_job * m)
            res.append({"scenario": "b) serverless SQL warehouse (Databricks 2X-Small, 4 DBU/h)", "case": k,
                        "billed_seconds": round(sec), "usd": sec / 3600 * dbu_h * dbu})
        for k in ("low", "mid", "high"):
            m = ASSUME["spark_runtime_multiplier"][k]
            sec = max(60, ASSUME["spark_startup_seconds"] + t_job * m)
            res.append({"scenario": "c) Spark cluster (EMR on EC2, 3 x m8g.xlarge)", "case": k, "billed_seconds": round(sec),
                        "usd": sec / 3600 * ASSUME["spark_nodes"] * (ec2 + emr)})
        return res

    def sweep(job_s: float) -> list[dict]:
        res = []
        for idle in ASSUME["serverless_idle_sweep_seconds"]:
            for k in ("low", "mid", "high"):
                sec, u = serverless_usd(job_s, ASSUME["serverless_runtime_multiplier"][k], idle, dbu_h, dbu)
                res.append({"idle_seconds": idle, "case": k, "billed_seconds": round(sec), "usd": u})
        return res

    t10 = base["intercept_s"] + base["slope_s_per_m_rows"] * base["rows12"] / 1e6 * 10
    out["serverless_idle_sweep"] = {"one_month_run": sweep(base["t12"] / 12), "year_backfill_1x": sweep(base["t12"]),
                                    "year_backfill_10x": sweep(t10)}
    # a year of twelve monthly runs, per option, highest estimate (so the comparison to engineer time is conservative)
    hi_idle = max(ASSUME["serverless_idle_sweep_seconds"])
    month_hi = {"a) single VM": max(x["usd"] for x in scenarios_month(base["t12"] / 12, ec2, emr, dbu_h, dbu)["a"]),
                "b) serverless, 600 s idle": max(x["usd"] for x in sweep(base["t12"] / 12) if x["idle_seconds"] == hi_idle),
                "c) Spark": max(x["usd"] for x in scenarios_month(base["t12"] / 12, ec2, emr, dbu_h, dbu)["c"])}
    eh = ASSUME["engineer_hour_usd"]
    out["engineer_time_comparison"] = {
        "engineer_hour_usd_assumed": eh, "why": ASSUME["engineer_hour_why"],
        "twelve_monthly_runs_highest_estimate_usd": {k: v * 12 for k, v in month_hi.items()},
        "years_of_monthly_runs_per_engineer_hour": {k: eh / (v * 12) for k, v in month_hi.items()}}
    out["year_backfill_1x"] = scenarios(1, "1x")
    out["year_backfill_10x"] = scenarios(10, "10x")
    # one average month, the normal monthly run
    mo_sec = base["t12"] / 12
    month = []
    for scen, key, sm in (("a", "vm_runtime_multiplier", "vm"), ("b", "serverless_runtime_multiplier", "sl"), ("c", "spark_runtime_multiplier", "sp")):
        for k in ("low", "mid", "high"):
            m = ASSUME[key][k]
            if scen == "a":
                sec, usdv = max(60, ASSUME["vm_startup_seconds"] + mo_sec * m), None
                usdv = sec / 3600 * ec2
            elif scen == "b":
                sec = max(60, ASSUME["serverless_idle_tail_seconds"] + mo_sec * m)
                usdv = sec / 3600 * dbu_h * dbu
            else:
                sec = max(60, ASSUME["spark_startup_seconds"] + mo_sec * m)
                usdv = sec / 3600 * ASSUME["spark_nodes"] * (ec2 + emr)
            month.append({"scenario": scen, "case": k, "billed_seconds": round(sec), "usd": usdv})
    out["one_month_run"] = month
    bytes_row = ASSUME["bq_bytes_per_row_logical"]
    rows12 = base["rows12"]
    bq_gib = 2 * rows12 * bytes_row / 2**30   # silver query reads the bronze table, gold query reads silver (about the same)
    out["bigquery_crosscheck"] = {"label": "ESTIMATE", "gib_processed_per_year_run": bq_gib,
                                  "usd_without_free_tier": bq_gib / 1024 * price["bigquery_on_demand_usd_per_tib"]["value"],
                                  "usd_at_10x_without_free_tier": 10 * bq_gib / 1024 * price["bigquery_on_demand_usd_per_tib"]["value"]}
    lake_gb = sum(f.stat().st_size for f in C.DATA.rglob("*.parquet")) / 1e9 if C.DATA.exists() else 0
    out["storage"] = {"lake_gb": lake_gb, "usd_per_month_1x": lake_gb * s3, "usd_per_month_10x": lake_gb * s3 * 10}

    # ---- 10x projection ----
    proj = {}
    for eng in engines:
        m = meas[eng]
        proj[eng] = {"rows_10x": m["rows12"] * 10,
                     "seconds_10x_linear_fit": m["intercept_s"] + m["slope_s_per_m_rows"] * m["rows12"] * 10 / 1e6,
                     "seconds_10x_pure_scaling": m["t12"] * 10}
        s = stress[eng]
        proj[eng]["stress"] = s
    out["projection"] = proj

    # triggers: rows/s on this PC and memory per row from the unpartitioned run
    trig = {}
    sd = stress["duckdb"]
    sp = stress["polars"]
    spl = stress.get("polars_lazy", {})
    trig["polars_lazy_unpartitioned_peak_mb"] = spl.get("peak_rss_mb")
    trig["polars_lazy_unpartitioned_seconds"] = spl.get("seconds")
    trig["polars_lazy_bytes_per_row_upper_bound"] = (spl["peak_rss_mb"] * 1e6 / spl["rows_in"]) if spl.get("peak_rss_mb") else None
    trig["duckdb_unpartitioned_peak_mb"] = sd.get("peak_rss_mb")
    trig["polars_unpartitioned_aborted"] = bool(sp.get("aborted"))
    trig["polars_unpartitioned_peak_mb"] = sp.get("peak_rss_mb")
    trig["duckdb_rows_per_second"] = base["rows_per_second_at_12"]
    for hours in (1, 4):
        trig[f"rows_per_{hours}h_window_this_pc"] = base["rows_per_second_at_12"] * 3600 * hours
        trig[f"rows_per_{hours}h_window_16vcpu_if_scaling_perfect"] = base["rows_per_second_at_12"] * 3600 * hours * 4
    out["triggers"] = trig
    (C.RESULTS / "cost_model_rev2.json").write_text(json.dumps(out, indent=2, default=str))
    write_md(out, price)
    print("wrote results/cost_model_rev2.json and results/cost_model_rev2.md")


def write_md(o: dict, price: dict) -> None:
    L = ["# Cost model and 10x projection, rev 2 (ESTIMATES, not measurements)", "",
         "Rev 2 adds the serverless idle-time range, the lazy Polars engine, and a comparison with engineer time. It uses the median "
         "peak memory of 3 runs. The first version, `cost_model.md`, is kept unchanged.", "",
         f"Prices were looked up on {o['prices_looked_up_on']}. They are public list prices, on-demand, US East. "
         "No discounts, savings plans, spot or commit. Every cloud figure below is an estimate built from the measured runtimes on this PC "
         "and the assumptions listed. None was measured on a cloud.", "", "## Measured inputs (this PC, 4 threads, median of 3)", "",
         "| engine | rows (12 months) | seconds, 12 months | seconds, 1 month | fit: seconds = a + b x million rows | R squared | peak memory, by month |",
         "|---|---:|---:|---:|---|---:|---:|"]
    for e, m in o["measured_inputs"].items():
        L.append(f"| {e} | {m['rows12']:,.0f} | {m['t12']:.1f} | {m['t1']:.1f} | {m['intercept_s']:.2f} + {m['slope_s_per_m_rows']:.3f} x M | "
                 f"{m['r2']:.4f} | {m['peak_mb_partitioned'] / 1000:.2f} GB |")
    L += ["", "## Assumptions", ""]
    A = o["assumptions"]
    L += [f"- Single VM: runtime on the VM = measured DuckDB runtime x {A['vm_runtime_multiplier']['low']} / {A['vm_runtime_multiplier']['mid']} / "
          f"{A['vm_runtime_multiplier']['high']} (low / mid / high). Reason: {A['vm_runtime_multiplier']['why']}. Plus {A['vm_startup_seconds']} s startup ({A['vm_startup_why']}).",
          f"- Serverless SQL warehouse: runtime = measured DuckDB runtime x {A['serverless_runtime_multiplier']['low']} / {A['serverless_runtime_multiplier']['mid']} / "
          f"{A['serverless_runtime_multiplier']['high']}. Reason: {A['serverless_runtime_multiplier']['why']}. Plus {A['serverless_idle_tail_seconds']} s idle tail ({A['serverless_idle_why']}).",
          f"- Spark cluster: {A['spark_nodes_why']}. Runtime = measured DuckDB runtime x {A['spark_runtime_multiplier']['low']} / {A['spark_runtime_multiplier']['mid']} / "
          f"{A['spark_runtime_multiplier']['high']}. Reason: {A['spark_runtime_multiplier']['why']}. Plus {A['spark_startup_seconds']} s startup ({A['spark_startup_why']}).",
          "- Billing minimum of 60 seconds is applied to every scenario. Data transfer, S3 requests, EBS, orchestration and engineer time are not included.",
          "- The multipliers are guesses with a stated reason, not benchmarks. Treat the low to high range as the answer, not the mid value.", "",
          "## Prices used", ""]
    L += [f"- EC2 m8g.xlarge on-demand {price['ec2_m8g_xlarge_usd_per_hour']['value']} USD/h. {price['ec2_m8g_xlarge_usd_per_hour']['source']}",
          f"- EMR uplift m8g.xlarge {price['emr_m8g_xlarge_uplift_usd_per_hour']['value']} USD/h. {price['emr_m8g_xlarge_uplift_usd_per_hour']['source']}",
          f"- Databricks SQL Serverless {price['databricks_sql_serverless_usd_per_dbu']['value']} USD/DBU, 2X-Small = 4 DBU/h. {price['databricks_sql_serverless_usd_per_dbu']['source']}; DBU/h from {price['databricks_sql_serverless_dbu_per_hour']['source']}",
          f"- BigQuery on-demand {price['bigquery_on_demand_usd_per_tib']['value']} USD/TiB. {price['bigquery_on_demand_usd_per_tib']['source']}",
          f"- S3 Standard {price['s3_standard_usd_per_gb_month']['value']} USD/GB-month. {price['s3_standard_usd_per_gb_month']['source']}", ""]

    def table(title: str, items: list[dict]) -> list[str]:
        out = ["", f"## {title}", "", "| scenario | low | mid | high | billed seconds (mid) |", "|---|---:|---:|---:|---:|"]
        names = []
        for x in items:
            if x["scenario"] not in names:
                names.append(x["scenario"])
        for n in names:
            g = {x["case"]: x for x in items if x["scenario"] == n}
            lbl = {"a": "a) single VM, DuckDB", "b": "b) serverless SQL warehouse", "c": "c) Spark cluster (EMR)"}.get(n, n)
            out.append(f"| {lbl} | {usd(g['low']['usd'])} | {usd(g['mid']['usd'])} | {usd(g['high']['usd'])} | {g['mid']['billed_seconds']:,} |")
        return out

    L += ["", "Rows in the three tables below use the 60 s idle tail for the serverless warehouse. The next section shows what longer "
          "idle times do."]
    L += table("ESTIMATE: one monthly run (about 3.4M rows)", o["one_month_run"])
    L += table("ESTIMATE: full-year backfill today (41.2M rows)", o["year_backfill_1x"])
    L += table("ESTIMATE: full-year backfill at 10x data (412M rows)", o["year_backfill_10x"])
    L += ["", "## ESTIMATE: serverless warehouse, cost against the idle time before it stops", "",
          "The idle tail is billed after the last query. 60 s is my assumption. The auto-stop time is a setting chosen by the "
          "owner of the warehouse, and I did not verify what the product default is, so this shows a range. Cost at the low / mid / high "
          "runtime multiplier.", "", "| job | idle 60 s | idle 300 s | idle 600 s |", "|---|---:|---:|---:|"]
    for key, label in (("one_month_run", "one monthly run"), ("year_backfill_1x", "full year today"), ("year_backfill_10x", "full year at 10x")):
        cells = []
        for idle in ASSUME["serverless_idle_sweep_seconds"]:
            g = {x["case"]: x["usd"] for x in o["serverless_idle_sweep"][key] if x["idle_seconds"] == idle}
            cells.append(f"{usd(g['low'])} / {usd(g['mid'])} / {usd(g['high'])}")
        L.append(f"| {label} | " + " | ".join(cells) + " |")
    e = o["engineer_time_comparison"]
    L += ["", "## Compute against engineer time (ESTIMATE, with one assumed rate)", "",
          f"Twelve monthly runs in a year, at the highest estimate for each option: "
          + ", ".join(f"{k} {usd(v)}" for k, v in e["twelve_monthly_runs_highest_estimate_usd"].items()) + ". "
          f"If an engineer hour is worth ${e['engineer_hour_usd_assumed']} ({e['why']}), one hour of engineering pays for about "
          + "; ".join(f"{v:,.0f} years of monthly runs on {k}" for k, v in e["years_of_monthly_runs_per_engineer_hour"].items())
          + ". The platform choice is decided by the people and operations it needs, not by the compute bill.", ""]
    b = o["bigquery_crosscheck"]
    L += ["", f"Pay-per-byte cross-check (BigQuery on-demand, ESTIMATE): about {b['gib_processed_per_year_run']:.1f} GiB processed for a year run, "
          f"{usd(b['usd_without_free_tier'])} before the 1 TiB monthly free tier, {usd(b['usd_at_10x_without_free_tier'])} at 10x. "
          f"Bytes come from standard column widths ({A['bq_why']}), not from a BigQuery run.",
          f"Storage (S3 Standard, ESTIMATE): the lake is {o['storage']['lake_gb']:.2f} GB, about {usd(o['storage']['usd_per_month_1x'])} per month, {usd(o['storage']['usd_per_month_10x'])} at 10x.", ""]
    L += ["## 10x projection", "", "Method: runtime is projected from a straight-line fit of the four measured points (1, 3, 6, 12 months). "
          "Memory is projected two ways, because 'ten times bigger' can mean two things.", ""]
    for e, p in o["projection"].items():
        L.append(f"- {e}: 10x rows = {p['rows_10x'] / 1e6:,.0f}M. Runtime on this PC from the fit: {p['seconds_10x_linear_fit'] / 60:.1f} minutes "
                 f"(simple 10 x measured: {p['seconds_10x_pure_scaling'] / 60:.1f} minutes).")
    sd, sp = o["projection"]["duckdb"]["stress"], o["projection"]["polars"]["stress"]
    spl = o["projection"].get("polars_lazy", {}).get("stress")
    L += ["", "- Ten times more months (more history, same partition size): memory follows the size of the largest month in the run, not the number of months. "
          "The 1, 3, 6 and 12 month runs show a rise from the 1 month to the 12 month cell (see the README), a separate 24 month run in one process "
          "(results/bench/memory-*) shows the peak tracking each month's row count with a small remaining drift, and nothing was measured beyond 24 months.",
          f"- Each partition ten times bigger: the stress test processes all 12 months as one partition (about 11x the largest month). "
          f"DuckDB: {sd.get('seconds', 'n/a')} s, peak {sd.get('peak_rss_mb', 0) / 1000:.2f} GB. "
          + (f"Polars: aborted by the 6 GB guard after {sp.get('seconds_until_abort', 'n/a')} s." if sp.get("aborted")
             else f"Polars: {sp.get('seconds', 'n/a')} s, peak {sp.get('peak_rss_mb', 0) / 1000:.2f} GB.")]
    if spl:
        L[-1] += (f" Lazy Polars (streaming): {spl.get('seconds', 'n/a')} s, peak {spl.get('peak_rss_mb', 0) / 1000:.2f} GB"
                  if not spl.get("aborted") else f" Lazy Polars: aborted by the {spl.get('guard_mb')} MB guard.")
    L.append("")
    T = o["triggers"]
    L += [f"Throughput on this PC (DuckDB, full pipeline): {T['duckdb_rows_per_second']:,.0f} rows per second. "
          f"A 1 hour window holds about {T['rows_per_1h_window_this_pc'] / 1e6:,.0f}M rows, a 4 hour window {T['rows_per_4h_window_this_pc'] / 1e6:,.0f}M rows "
          f"on this machine (4 threads). A 16 vCPU VM would hold up to 4x that only if the job scaled perfectly, which is an upper bound and was not measured.", ""]
    (C.RESULTS / "cost_model_rev2.md").write_text("\n".join(L) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
