"""Build the four images in docs/ from results files only. python -m pipeline.charts [--bench DIR] [--stress DIR]"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

from . import config as C

DOCS = C.ROOT / "docs"
COL = {"duckdb": "#1f6fb4", "polars": "#d9731a", "polars_lazy": "#7b4fb0"}
LABEL = {"duckdb": "DuckDB", "polars": "Polars (eager)", "polars_lazy": "Polars (lazy, streaming)"}
ENGS = ("duckdb", "polars", "polars_lazy")
INK, MUTED = "#222222", "#6b6b6b"
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.edgecolor": MUTED, "axes.labelcolor": INK, "text.color": INK, "figure.dpi": 140})


def load_summary(bench: Path) -> list[dict]:
    with open(bench / "summary.csv") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for k in ("months", "reps", "rows_in"):
            r[k] = int(r[k])
        for k in ("median_seconds", "min_seconds", "max_seconds", "median_peak_rss_mb", "max_peak_rss_mb"):
            r[k] = float(r[k])
    return rows


def totals(rows: list[dict]) -> dict:
    """(engine, months) -> dict(rows, seconds, min, max, peak)"""
    out: dict = {}
    for r in rows:
        k = (r["engine"], r["months"])
        o = out.setdefault(k, {"rows": 0, "sec": 0.0, "lo": 0.0, "hi": 0.0, "peak": 0.0})
        if r["stage"] == "bronze":
            o["rows"] = r["rows_in"]
        o["sec"] += r["median_seconds"]
        o["lo"] += r["min_seconds"]
        o["hi"] += r["max_seconds"]
        o["peak"] = max(o["peak"], r["median_peak_rss_mb"])
    return out


def scaling(rows: list[dict]) -> None:
    t = totals(rows)
    engs = [e for e in ENGS if any(k[0] == e for k in t)]
    fig, ax = plt.subplots(1, 2, figsize=(11, 4.4), gridspec_kw={"width_ratios": [1.15, 1]})
    for eng in engs:
        ks = sorted(k for k in t if k[0] == eng)
        x = [t[k]["rows"] / 1e6 for k in ks]
        y = [t[k]["sec"] for k in ks]
        ax[0].plot(x, y, "-o", color=COL[eng], lw=2, label=LABEL[eng])
        ax[0].fill_between(x, [t[k]["lo"] for k in ks], [t[k]["hi"] for k in ks], color=COL[eng], alpha=0.15, lw=0)
        ax[0].annotate(f"{y[-1]:.0f} s", (x[-1], y[-1]), textcoords="offset points", xytext=(6, -3), color=COL[eng])
    ax[0].set_xlabel("rows processed (millions)")
    ax[0].set_ylabel("seconds, bronze + silver + gold")
    ax[0].set_title("Runtime vs data size (median of 3; band = sum of per-stage min and max)", loc="left", fontsize=10)
    ax[0].legend(frameon=False, loc="upper left")
    ax[0].set_xlim(0, max(t[k]["rows"] for k in t) / 1e6 * 1.12)
    ax[0].set_ylim(bottom=0)
    stages = ["bronze", "silver", "gold"]
    shade = {"bronze": 1.0, "silver": 0.65, "gold": 0.35}
    for i, eng in enumerate(engs):
        bottom = 0.0
        for s in stages:
            v = next(r["median_seconds"] for r in rows if r["engine"] == eng and r["months"] == 12 and r["stage"] == s)
            ax[1].bar(i, v, bottom=bottom, color=COL[eng], alpha=shade[s], width=0.55)
            if v > 3:
                ax[1].text(i, bottom + v / 2, f"{s} {v:.0f} s", ha="center", va="center", color="white", fontsize=8.5)
            bottom += v
    ax[1].set_xticks(range(len(engs)), [LABEL[e].replace(" (", "\n(") for e in engs], fontsize=8.5)
    ax[1].set_ylabel("seconds, 12 months (41.2M rows)")
    ax[1].set_title("Where the time goes at 12 months", loc="left", fontsize=10)
    if "polars_lazy" in engs:
        fig.text(0.01, 0.005, "Lazy Polars was run later than the other two, while other jobs were using the PC, so compare its "
                 "seconds with care. Its memory is not affected.", fontsize=7.5, color=MUTED)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(DOCS / "scaling_curve.png")
    plt.close(fig)


def memory(rows: list[dict], stress: dict) -> None:
    fig, ax = plt.subplots(1, 2, figsize=(11.5, 4.4), gridspec_kw={"width_ratios": [1.1, 1.1]})
    engs = [e for e in ENGS if any(r["engine"] == e for r in rows)]
    for eng in engs:
        pts = sorted((r["months"], r["median_peak_rss_mb"] / 1000) for r in rows if r["engine"] == eng and r["stage"] == "silver")
        ax[0].plot([p[0] for p in pts], [p[1] for p in pts], "-", marker="o", ms=4, color=COL[eng], lw=1.8,
                   label=f"{LABEL[eng]}, silver stage")
    ax[0].axhline(6, color="#b00020", lw=1, ls="-")
    ax[0].text(0.6, 6.05, "6 GB guard (first runs)", color="#b00020", fontsize=8.5, va="bottom")
    ax[0].axhline(4, color="#b00020", lw=1, ls=":")
    ax[0].text(0.6, 4.05, "4 GB guard (lazy runs)", color="#b00020", fontsize=8.5, va="bottom")
    ax[0].set_xticks([1, 3, 6, 12])
    ax[0].set_xlabel("months in the run (processed one partition at a time)")
    ax[0].set_ylabel("peak memory, GB (process working set)")
    ax[0].set_ylim(0, 6.8)
    ax[0].set_title("Partitioned by month: memory grows slowly (silver stage)", loc="left", fontsize=10)
    ax[0].legend(frameon=False, fontsize=7.5, loc="center right")
    labels, vals, cols, hatch = [], [], [], []
    for eng in engs:
        norm = next(r["median_peak_rss_mb"] for r in rows if r["engine"] == eng and r["months"] == 12 and r["stage"] == "silver")
        short = {"duckdb": "DuckDB", "polars": "Polars\neager", "polars_lazy": "Polars\nlazy"}[eng]
        labels += [f"{short}\nby month"]
        vals += [norm / 1000]
        cols += [COL[eng]]
        hatch += [""]
        s = stress.get(eng, {})
        labels += [f"{short}\n12 at once"]
        vals += [(s.get("peak_rss_mb") or s.get("guard_mb") or 6000) / 1000]
        cols += [COL[eng]]
        hatch += ["//" if not s.get("aborted") else "xx"]
    bars = ax[1].bar(range(len(vals)), vals, color=cols, width=0.6)
    for b, h in zip(bars, hatch):
        b.set_hatch(h)
        b.set_alpha(0.9 if not h else 0.55)
    for i, v in enumerate(vals):
        eng = engs[i // 2]
        s = stress.get(eng, {})
        txt = f"{v:.1f} GB" if not (i % 2 and s.get("aborted")) else f"killed at\n{v:.1f} GB guard"
        ax[1].text(i, v + 0.1, txt, ha="center", fontsize=8)
    ax[1].axhline(6, color="#b00020", lw=1)
    ax[1].set_xticks(range(len(vals)), labels, fontsize=7.5)
    ax[1].set_ylim(0, 6.8)
    ax[1].set_ylabel("silver stage peak memory, GB")
    ax[1].set_title("Same job, by month and as one partition", loc="left", fontsize=10)
    fig.tight_layout()
    fig.savefig(DOCS / "peak_memory.png")
    plt.close(fig)


def dq() -> None:
    reps = [json.loads(p.read_text()) for p in sorted(C.DQ_DIR.glob("dq_*.json"))]
    reps = [r for r in reps if r.get("status") == "ok"]
    n_in = sum(r["rows_in"] for r in reps)
    first: dict[str, int] = {}
    for r in reps:
        for x in r["rules"]:
            first[x["code"]] = first.get(x["code"], 0) + x["rows_first_reason"]
    items = sorted(first.items(), key=lambda kv: kv[1])
    fig, ax = plt.subplots(figsize=(9.5, 4.6))
    ax.barh([k for k, _ in items], [v for _, v in items], color="#1f6fb4")
    ax.set_xscale("symlog", linthresh=10)
    for i, (k, v) in enumerate(items):
        ax.text(v * 1.15 + 1, i, f"{v:,}  ({v / n_in:.3%} of rows)", va="center", fontsize=8.5)
    ax.set_xlim(1, max(v for _, v in items) * 12)
    tot = sum(v for _, v in items)
    ax.set_title(f"Quarantined rows by first failing rule, 2024 ({tot:,} of {n_in:,} rows = {tot / n_in:.2%}; log scale)",
                 loc="left", fontsize=10)
    ax.set_xlabel("rows")
    fig.tight_layout()
    fig.savefig(DOCS / "dq_quarantine.png")
    plt.close(fig)


def box(ax, x, y, w, h, text, fc="#eef3f9", ec="#1f6fb4", fs=9, bold=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=fc, ec=ec, lw=1.3))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, fontweight="bold" if bold else None)


def arrow(ax, x0, y0, x1, y1, color="#444444", style="-|>", ls="-"):
    ax.add_patch(FancyArrowPatch((x0, y0), (x1, y1), arrowstyle=style, mutation_scale=12, color=color, lw=1.3, ls=ls))


def architecture() -> None:
    fig, ax = plt.subplots(figsize=(11.5, 5.2))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 5.4)
    ax.axis("off")
    box(ax, 0.1, 3.7, 1.9, 0.9, "NYC TLC\npublic files\n(12 monthly Parquet)", fc="#f4f4f4", ec="#888888")
    box(ax, 2.5, 3.7, 1.9, 0.9, "fetch\nresume + size check\n+ sha256 manifest", fc="#f4f4f4", ec="#888888")
    box(ax, 4.9, 3.7, 1.9, 0.9, "schema check\n(Parquet footer only)\nok / warn / REJECT", fc="#fff4e5", ec="#d9731a")
    box(ax, 7.3, 3.7, 1.6, 0.9, "BRONZE\ncanonical names\n+ row id, source", bold=False)
    box(ax, 9.3, 3.7, 1.4, 0.9, "SILVER\ntyped, cents,\ndeduplicated")
    box(ax, 9.3, 1.85, 1.4, 0.9, "GOLD\ndaily_zone_metrics\nhourly_demand")
    box(ax, 7.0, 1.85, 1.9, 0.9, "QUARANTINE\nfull row + reason\ncode(s), never dropped", fc="#fdecea", ec="#b00020")
    box(ax, 4.0, 1.85, 2.5, 0.9, "DQ report per month\nin = silver + quarantine\nby rule, alert thresholds", fc="#eef7ee", ec="#2e7d32")
    box(ax, 0.1, 1.85, 3.4, 0.9, "publish: write to temp dir, then swap ONE\nmonth=YYYY-MM partition (idempotent)", fc="#f4f4f4", ec="#888888")
    for a, b in [(2.0, 2.5), (4.4, 4.9), (6.8, 7.3), (8.9, 9.3)]:
        arrow(ax, a, 4.15, b, 4.15)
    arrow(ax, 10.0, 3.7, 10.0, 2.75)
    arrow(ax, 9.3, 4.0, 8.4, 2.75, color="#b00020")
    arrow(ax, 7.0, 2.3, 6.5, 2.3, color="#2e7d32")
    arrow(ax, 5.85, 4.62, 5.85, 5.05, color="#d9731a", ls="--")
    ax.text(6.0, 5.2, "rejected month stops here, others continue", fontsize=8.5, color="#d9731a", ha="left")
    ax.text(0.1, 1.25, "Both engines implement the same three stages and write the same files:", fontsize=9.5, fontweight="bold")
    box(ax, 0.1, 0.25, 2.6, 0.7, "DuckDB (primary)\nSQL, spills to disk", fc="#eaf2fa", ec=COL["duckdb"])
    box(ax, 3.0, 0.25, 2.6, 0.7, "Polars (comparison)\neager and lazy versions", fc="#fdf1e6", ec=COL["polars"])
    box(ax, 6.0, 0.25, 4.7, 0.7, "Each stage is measured in its own process:\nseconds, peak memory, bytes read and written", fc="#f4f4f4", ec="#888888")
    fig.tight_layout()
    fig.savefig(DOCS / "architecture.png")
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bench", required=True)
    ap.add_argument("--stress", required=True)
    ap.add_argument("--lazy-bench", help="benchmark folder of the lazy Polars engine (optional)")
    ap.add_argument("--lazy-stress", help="stress folder of the lazy Polars engine (optional)")
    a = ap.parse_args()
    DOCS.mkdir(exist_ok=True)
    rows = load_summary(Path(a.bench))
    if a.lazy_bench:
        rows += load_summary(Path(a.lazy_bench))
    stress = {}
    for eng in ("duckdb", "polars"):
        p = Path(a.stress) / f"stress_{eng}.json"
        if p.exists():
            stress[eng] = json.loads(p.read_text())
    if a.lazy_stress:
        stress["polars_lazy"] = json.loads((Path(a.lazy_stress) / "stress_polars_lazy.json").read_text())
    scaling(rows)
    memory(rows, stress)
    dq()
    architecture()


if __name__ == "__main__":
    main()
