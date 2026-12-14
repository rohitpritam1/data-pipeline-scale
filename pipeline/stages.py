"""Orchestration of bronze -> silver -> gold for one month, with atomic partition publish."""
from __future__ import annotations

import csv
import json
import os
import shutil
import uuid
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import config as C
from . import rules
from .hashing import sha256  # noqa: F401  (re-exported, used by cli status)
from .logs import log
from .metrics import Measure
from .schema import SchemaCheck, check_schema
from .validate import validate_gold

STAGES = ["bronze", "silver", "gold"]


class SchemaDrift(Exception):
    def __init__(self, check: SchemaCheck):
        super().__init__(f"{check.file}: {'; '.join(check.problems)}")
        self.check = check


class ValidationError(Exception):
    pass


def get_engine(name: str):
    if name == "duckdb":
        from .engines import duckdb_engine as e
    elif name == "polars":
        from .engines import polars_engine as e
    elif name == "polars_lazy":
        from .engines import polars_lazy_engine as e
    else:
        raise ValueError(f"unknown engine {name!r}")
    return e


def zone_ids() -> list[int]:
    with open(C.ZONES_CSV, newline="", encoding="utf-8") as f:
        return sorted(int(r["LocationID"]) for r in csv.DictReader(f))


def part_dir(layer: Path, month: str, *sub: str) -> Path:
    return layer.joinpath(*sub, f"month={month}")


def publish(tmp_part: Path, final_part: Path) -> None:
    """Replace exactly one partition directory. The old one is removed only after the new one is in place.
    Two renames are not one atomic step: a crash between them leaves this partition missing until the month is
    re-run. Layers are published one after another too (see README, honest limits)."""
    final_part.parent.mkdir(parents=True, exist_ok=True)
    old = None
    if final_part.exists():
        old = final_part.with_name(final_part.name + ".old")
        shutil.rmtree(old, ignore_errors=True)
        os.replace(final_part, old)
    os.replace(tmp_part, final_part)
    if old:
        shutil.rmtree(old, ignore_errors=True)


def period_of(month: str) -> tuple[str, str]:
    y, m = map(int, month.split("-"))
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    return f"{y:04d}-{m:02d}-01 00:00:00", f"{ny:04d}-{nm:02d}-01 00:00:00"


def _size(paths) -> int:
    return sum(Path(p).stat().st_size for p in paths)


def run_bronze(engine, month: str, raw: Path, check: SchemaCheck, tmp: Path) -> dict:
    tp = tmp / "bronze" / f"month={month}"
    tp.mkdir(parents=True)
    with Measure() as m:
        res = engine.bronze(raw, check.mapping, tp / "part-0.parquet", tmp / "spill")
    meta = {"source_file": raw.name, "source_bytes": raw.stat().st_size, "source_sha256": sha256(raw),
            "rows": res["rows_out"], "schema_status": check.status, "schema_warnings": check.warnings}
    (tp / "_meta.json").write_text(json.dumps(meta, indent=2, sort_keys=True))
    publish(tp, part_dir(C.BRONZE_DIR, month))
    m.metrics.extra = {"rows_in": res["rows_out"], "rows_out": res["rows_out"], "bytes_in": raw.stat().st_size,
                       "bytes_out": _size(part_dir(C.BRONZE_DIR, month).glob("*.parquet"))}
    return m.metrics.as_dict()


def run_silver(engine, month: str, tmp: Path) -> dict:
    bfiles = sorted(part_dir(C.BRONZE_DIR, month).glob("*.parquet"))
    if not bfiles:
        raise FileNotFoundError(f"no bronze partition for {month}; run the bronze stage first")
    ps, pe = period_of(month)
    ts = tmp / "silver" / f"month={month}"
    tq = tmp / "quarantine" / f"month={month}"
    ts.mkdir(parents=True)
    tq.mkdir(parents=True)
    with Measure() as m:
        res = engine.silver(bfiles, ps, pe, zone_ids(), ts / "part-0.parquet", tq / "part-0.parquet", tmp / "spill")
    if res["rows_silver"] + res["rows_quarantine"] != res["rows_in"]:
        raise ValidationError(f"{month}: silver {res['rows_silver']} + quarantine {res['rows_quarantine']} "
                              f"!= in {res['rows_in']}")
    publish(ts, part_dir(C.SILVER_DIR, month))
    publish(tq, part_dir(C.QUAR_DIR, month))
    m.metrics.extra = {**res, "rows_out": res["rows_silver"], "bytes_in": _size(bfiles),
                       "bytes_out": _size(part_dir(C.SILVER_DIR, month).glob("*.parquet"))
                       + _size(part_dir(C.QUAR_DIR, month).glob("*.parquet"))}
    return m.metrics.as_dict()


def run_gold(engine, month: str, tmp: Path) -> dict:
    sfiles = sorted(part_dir(C.SILVER_DIR, month).glob("*.parquet"))
    if not sfiles:
        raise FileNotFoundError(f"no silver partition for {month}; run the silver stage first")
    td = tmp / "gold" / "daily_zone_metrics" / f"month={month}"
    th = tmp / "gold" / "hourly_demand" / f"month={month}"
    td.mkdir(parents=True)
    th.mkdir(parents=True)
    with Measure() as m:
        res = engine.gold(sfiles, C.ZONES_CSV, td / "part-0.parquet", th / "part-0.parquet", tmp / "spill")
    problems = validate_gold(td / "part-0.parquet", th / "part-0.parquet", month, res["rows_in"])
    if problems:
        raise ValidationError(f"{month} gold validation failed: {problems}")
    publish(td, part_dir(C.GOLD_DIR, month, "daily_zone_metrics"))
    publish(th, part_dir(C.GOLD_DIR, month, "hourly_demand"))
    m.metrics.extra = {**res, "rows_out": res["rows_daily"] + res["rows_hourly"], "bytes_in": _size(sfiles),
                       "bytes_out": _size(part_dir(C.GOLD_DIR, month, "daily_zone_metrics").glob("*.parquet"))
                       + _size(part_dir(C.GOLD_DIR, month, "hourly_demand").glob("*.parquet"))}
    return m.metrics.as_dict()


def dq_report(month: str, engine: str, check: SchemaCheck | None, status: str = "ok") -> dict:
    """Per-month data-quality report: counts in / out / quarantined, by rule. Written to results/dq/."""
    C.DQ_DIR.mkdir(parents=True, exist_ok=True)
    rep: dict = {"month": month, "engine": engine, "status": status}
    if check is not None:
        rep["schema"] = check.as_dict()
    meta_p = part_dir(C.BRONZE_DIR, month) / "_meta.json"
    sp = sorted(part_dir(C.SILVER_DIR, month).glob("*.parquet"))
    qp = sorted(part_dir(C.QUAR_DIR, month).glob("*.parquet"))
    if status == "ok" and sp and qp and meta_p.exists():
        meta = json.loads(meta_p.read_text())
        n_s = sum(pq.ParquetFile(p).metadata.num_rows for p in sp)
        q = pq.read_table(qp[0], columns=["reason_primary", "reasons"])
        n_q = q.num_rows
        n_in = meta["rows"]
        first = {r["values"]: r["counts"] for r in pc.value_counts(q["reason_primary"]).to_pylist()} if n_q else {}
        anyc: dict[str, int] = {}
        if n_q:
            flat = pc.list_flatten(pc.split_pattern(q["reasons"], "|"))
            anyc = {r["values"]: r["counts"] for r in pc.value_counts(flat).to_pylist()}
        rep.update({
            "source_sha256": meta["source_sha256"], "rows_in": n_in, "rows_silver": n_s, "rows_quarantined": n_q,
            "reconciles": n_s + n_q == n_in, "quarantine_rate": round(n_q / n_in, 6) if n_in else None,
            "rules": [{"code": c, "description": d, "rows_failing": anyc.get(c, 0), "rows_first_reason": first.get(c, 0)}
                      for c, d in rules.RULES],
        })
        rep["alerts"] = alerts_for(rep)
    (C.DQ_DIR / f"dq_{month}.json").write_text(json.dumps(rep, indent=2))
    return rep


# Alert thresholds. Set after looking at the 12 months of 2024 (see docs/RUNBOOK.md), not tuned on a holdout.
QUARANTINE_WARN = 0.06
QUARANTINE_FAIL = 0.15


def alerts_for(rep: dict) -> list[str]:
    out = []
    if not rep.get("reconciles", True):
        out.append("FAIL: in != silver + quarantine")
    qr = rep.get("quarantine_rate") or 0
    if qr > QUARANTINE_FAIL:
        out.append(f"FAIL: quarantine rate {qr:.1%} above {QUARANTINE_FAIL:.0%}")
    elif qr > QUARANTINE_WARN:
        out.append(f"WARN: quarantine rate {qr:.1%} above {QUARANTINE_WARN:.0%}")
    if rep.get("schema", {}).get("status") == "warn":
        out.append("WARN: schema warnings (see schema.warnings)")
    return out


def run_month(engine_name: str, month: str, stages: list[str], raw_dir: Path | None = None) -> dict:
    """Run the requested stages for one month. Returns a dict of per-stage metrics. Raises SchemaDrift."""
    engine = get_engine(engine_name)
    raw = (raw_dir or C.RAW_DIR) / f"yellow_tripdata_{month}.parquet"
    out: dict = {"month": month, "engine": engine_name}
    check = None
    if "bronze" in stages:
        if not raw.exists():
            raise FileNotFoundError(f"{raw.name} has not arrived yet (see docs/RUNBOOK.md, late files)")
        check = check_schema(raw)
        log("schema_check", month=month, status=check.status, problems=check.problems, warnings=check.warnings)
        if check.status == "fail":
            dq_report(month, engine_name, check, status="rejected_schema_drift")
            raise SchemaDrift(check)
    tmp = C.DATA / "_tmp" / uuid.uuid4().hex[:8]
    tmp.mkdir(parents=True, exist_ok=True)
    try:
        for st in stages:
            log("stage_start", month=month, stage=st, engine=engine_name)
            if st == "bronze":
                met = run_bronze(engine, month, raw, check, tmp)
            elif st == "silver":
                met = run_silver(engine, month, tmp)
            elif st == "gold":
                met = run_gold(engine, month, tmp)
            else:
                raise ValueError(st)
            out[st] = met
            log("stage_end", month=month, stage=st, engine=engine_name, **met)
        if "silver" in stages:
            rep = dq_report(month, engine_name, check)
            out["dq"] = {k: rep.get(k) for k in ("rows_in", "rows_silver", "rows_quarantined", "alerts")}
            for a in rep.get("alerts", []):
                log("dq_alert", level="warning", month=month, alert=a)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return out
