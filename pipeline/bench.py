"""Benchmark runner. Every (engine, months, repetition, stage) runs in its OWN fresh Python process so that
peak memory is attributable to that stage. Results go to results/bench/<timestamp>/ and are never overwritten.

  python -m pipeline.bench scaling [--reps 3]     runtime + peak RSS vs months, both engines
  python -m pipeline.bench stress                  all 12 months as one partition, both engines
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics as st
import subprocess
import sys
import time
from pathlib import Path

from . import config as C

PY = sys.executable
ENGINES = ["duckdb", "polars"]
SIZES = [1, 3, 6, 12]
STAGES = ["bronze", "silver", "gold"]
LIMIT_MB = 6000


def months_for(n: int) -> str:
    return f"2024-01..2024-{n:02d}"


def env_for(lake: Path, outdir: Path) -> dict:
    e = dict(os.environ)
    e.update(PIPELINE_DATA_DIR=str(lake), PIPELINE_DQ_DIR=str(outdir / "dq_scratch"), PIPELINE_QUIET="1",
             PIPELINE_LOG_FILE=str(outdir / "pipeline.jsonl"), PIPELINE_RSS_LIMIT_MB=str(LIMIT_MB),
             POLARS_MAX_THREADS=str(C.THREADS), PYTHONUTF8="1")
    return e


def run_stage(engine: str, n: int, stage: str, lake: Path, outdir: Path) -> dict:
    mfile = outdir / f"_m_{engine}_{n}_{stage}.json"
    t0 = time.perf_counter()
    cp = subprocess.run([PY, "-m", "pipeline", "run", "--months", months_for(n), "--engine", engine,
                         "--stages", stage, "--metrics-out", str(mfile)],
                        env=env_for(lake, outdir), capture_output=True, text=True,
                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    wall = time.perf_counter() - t0
    if cp.returncode != 0:
        return {"engine": engine, "months": n, "stage": stage, "ok": False, "returncode": cp.returncode,
                "stderr_tail": cp.stdout[-300:] + cp.stderr[-300:]}
    d = json.loads(mfile.read_text())
    mfile.unlink()
    per = [r[stage] for r in d["results"]]
    rows_in = sum(p.get("rows_in", 0) for p in per)
    return {"engine": engine, "months": n, "stage": stage, "ok": True,
            "seconds": round(sum(p["seconds"] for p in per), 3), "process_seconds": round(wall, 3),
            "peak_rss_mb": max(p["peak_rss_mb"] for p in per) if per else 0,
            "rows_in": rows_in, "bytes_in": sum(p.get("bytes_in", 0) for p in per),
            "bytes_out": sum(p.get("bytes_out", 0) for p in per),
            "io_read_mb": round(sum(p["io_read_mb"] for p in per), 1),
            "io_write_mb": round(sum(p["io_write_mb"] for p in per), 1),
            "files_in": n}


def scaling(reps: int) -> Path:
    outdir = C.RESULTS / "bench" / time.strftime("%Y%m%d-%H%M%S")
    outdir.mkdir(parents=True)
    raw = outdir / "raw.jsonl"
    meta = {"started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "python": sys.version.split()[0],
            "threads": C.THREADS, "duckdb_memory_limit": C.DUCKDB_MEMORY_LIMIT, "reps": reps, "sizes": SIZES,
            "rss_guard_mb": LIMIT_MB}
    import duckdb
    import polars
    meta.update(duckdb=duckdb.__version__, polars=polars.__version__, cpu_logical=os.cpu_count())
    (outdir / "meta.json").write_text(json.dumps(meta, indent=2))
    scratch = C.DATA.parent / "bench_lake"
    for rep in range(1, reps + 1):
        for n in SIZES:
            for engine in ENGINES:
                lake = scratch / f"{engine}_{n}_{rep}"
                shutil.rmtree(lake, ignore_errors=True)
                for stage in STAGES:
                    r = run_stage(engine, n, stage, lake, outdir)
                    r["rep"] = rep
                    with open(raw, "a") as f:
                        f.write(json.dumps(r) + "\n")
                    print(rep, n, engine, stage, r.get("seconds"), r.get("peak_rss_mb"), r["ok"], flush=True)
                shutil.rmtree(lake, ignore_errors=True)
    summarize(outdir)
    return outdir


def summarize(outdir: Path) -> None:
    rows = [json.loads(x) for x in (outdir / "raw.jsonl").read_text().splitlines()]
    import csv
    keys = sorted({(r["engine"], r["months"], r["stage"]) for r in rows if r["ok"]},
                  key=lambda k: (k[0], k[1], STAGES.index(k[2])))
    with open(outdir / "summary.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["engine", "months", "stage", "reps", "median_seconds", "min_seconds", "max_seconds",
                    "median_peak_rss_mb", "max_peak_rss_mb", "rows_in", "bytes_in_mb", "io_read_mb_median",
                    "bytes_out_mb"])
        for k in keys:
            g = [r for r in rows if r["ok"] and (r["engine"], r["months"], r["stage"]) == k]
            s = [r["seconds"] for r in g]
            m = [r["peak_rss_mb"] for r in g]
            w.writerow([*k, len(g), round(st.median(s), 3), min(s), max(s), round(st.median(m), 1), max(m),
                        g[0]["rows_in"], round(g[0]["bytes_in"] / 1e6, 1),
                        round(st.median([r["io_read_mb"] for r in g]), 1), round(g[0]["bytes_out"] / 1e6, 1)])


def stress() -> Path:
    outdir = C.RESULTS / "bench" / ("stress-" + time.strftime("%Y%m%d-%H%M%S"))
    outdir.mkdir(parents=True)
    for engine in ENGINES:
        out = outdir / f"stress_{engine}.json"
        e = env_for(C.DATA, outdir)
        e["PIPELINE_DATA_DIR"] = str(C.DATA)
        t0 = time.perf_counter()
        cp = subprocess.run([PY, "-m", "pipeline.stress", "--engine", engine, "--out", str(out)], env=e,
                            capture_output=True, text=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        if cp.returncode != 0 and not out.exists():
            out.write_text(json.dumps({"engine": engine, "aborted": True, "returncode": cp.returncode,
                                       "guard_mb": LIMIT_MB, "seconds_until_abort": round(time.perf_counter() - t0, 1),
                                       "stdout_tail": cp.stdout[-200:]}, indent=2))
        print(engine, out.read_text()[:400], flush=True)
    return outdir


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["scaling", "stress"])
    ap.add_argument("--reps", type=int, default=3)
    a = ap.parse_args()
    print(scaling(a.reps) if a.what == "scaling" else stress())
