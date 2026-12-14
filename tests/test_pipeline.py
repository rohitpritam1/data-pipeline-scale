"""Idempotency, partition isolation, gold schema, engine parity and schema-drift handling."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from pipeline import config as C
from pipeline import stages
from pipeline.schema import check_schema
from pipeline.tables import GOLD_SCHEMAS
from pipeline.validate import schema_matches, validate_gold

from .conftest import make_raw

ENGINES = ["duckdb", "polars", "polars_lazy"]


def tree_hashes(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file()}


def lake_hashes() -> dict[str, str]:
    out = {}
    for layer in (C.BRONZE_DIR, C.SILVER_DIR, C.QUAR_DIR, C.GOLD_DIR):
        out.update({f"{layer.name}/{k}": v for k, v in tree_hashes(layer).items()})
    return out


@pytest.mark.parametrize("engine", ENGINES)
def test_rerun_is_idempotent(lake, engine):
    exp = make_raw(C.RAW_DIR / "yellow_tripdata_2024-03.parquet", "2024-03")
    stages.run_month(engine, "2024-03", stages.STAGES)
    first = lake_hashes()
    assert first, "nothing was written"
    stages.run_month(engine, "2024-03", stages.STAGES)
    second = lake_hashes()
    assert first == second, "re-running the same month changed the output bytes"
    rep = json.loads((C.DQ_DIR / "dq_2024-03.json").read_text())
    assert rep["rows_in"] == exp["rows"] and rep["reconciles"]
    assert rep["rows_quarantined"] == exp["bad"] + exp["dups"]
    assert not list(C.DATA.glob("_tmp/*")), "temporary directories were left behind"


@pytest.mark.parametrize("engine", ENGINES)
def test_rerun_replaces_only_its_own_partition(lake, engine):
    for m in ("2024-03", "2024-04"):
        make_raw(C.RAW_DIR / f"yellow_tripdata_{m}.parquet", m, seed=int(m[-1]))
        stages.run_month(engine, m, stages.STAGES)
    before = lake_hashes()
    mtimes = {p: p.stat().st_mtime_ns for p in C.SILVER_DIR.rglob("*.parquet") if "month=2024-04" in str(p)}
    # the March file is corrected and re-delivered with different content
    make_raw(C.RAW_DIR / "yellow_tripdata_2024-03.parquet", "2024-03", n=1500, seed=99)
    stages.run_month(engine, "2024-03", stages.STAGES)
    after = lake_hashes()
    changed = {k for k in after if before.get(k) != after[k]}
    assert changed and all("month=2024-03" in k for k in changed)
    assert {k: v for k, v in after.items() if "month=2024-04" in k} == \
           {k: v for k, v in before.items() if "month=2024-04" in k}
    assert mtimes == {p: p.stat().st_mtime_ns for p in mtimes}


@pytest.mark.parametrize("engine", ENGINES)
def test_gold_schema_and_invariants(lake, engine):
    exp = make_raw(C.RAW_DIR / "yellow_tripdata_2024-03.parquet", "2024-03")
    stages.run_month(engine, "2024-03", stages.STAGES)
    for name, schema in GOLD_SCHEMAS.items():
        f = next(stages.part_dir(C.GOLD_DIR, "2024-03", name).glob("*.parquet"))
        assert schema_matches(f, schema) == []
    d = next(stages.part_dir(C.GOLD_DIR, "2024-03", "daily_zone_metrics").glob("*.parquet"))
    h = next(stages.part_dir(C.GOLD_DIR, "2024-03", "hourly_demand").glob("*.parquet"))
    assert validate_gold(d, h, "2024-03", exp["good"]) == []
    t = pq.read_table(d)
    assert pc.sum(t["trips"]).as_py() == exp["good"]
    assert pc.min(t["p50_duration_min"]).as_py() > 0
    # a wrong row count must be caught
    assert validate_gold(d, h, "2024-03", exp["good"] + 1)


def test_gold_validation_rejects_wrong_schema(tmp_path):
    bad = tmp_path / "x.parquet"
    pq.write_table(pa.table({"pickup_date": [1], "trips": [1]}), bad)
    assert schema_matches(bad, GOLD_SCHEMAS["daily_zone_metrics"])


def test_engines_agree(lake):
    """Same inputs, same outputs. Exact for integer/string columns, 1e-9 relative for floats
    (Polars divides by a constant using a reciprocal, which can differ from IEEE division in the last bit)."""
    make_raw(C.RAW_DIR / "yellow_tripdata_2024-03.parquet", "2024-03")
    tables = {}
    for eng in ENGINES:
        for layer in (C.BRONZE_DIR, C.SILVER_DIR, C.QUAR_DIR, C.GOLD_DIR):
            if layer.exists():
                import shutil
                shutil.rmtree(layer)
        stages.run_month(eng, "2024-03", stages.STAGES)
        tables[eng] = {str(p.relative_to(C.DATA)): pq.read_table(p) for p in sorted(C.DATA.rglob("*.parquet"))}
    for other in ("polars", "polars_lazy"):
        _assert_same(tables["duckdb"], tables[other])


def _assert_same(duck: dict, other: dict) -> None:
    assert duck.keys() == other.keys()
    for name, a in duck.items():
        b = other[name]
        assert [(f.name, str(f.type).replace("large_string", "string")) for f in a.schema] == \
               [(f.name, str(f.type).replace("large_string", "string")) for f in b.schema], name
        assert a.num_rows == b.num_rows, name
        for col in a.column_names:
            x, y = a[col], b[col]
            if pa.types.is_floating(x.type):
                diff = pc.max(pc.abs(pc.subtract(x, y))).as_py() or 0.0
                scale = pc.max(pc.abs(x)).as_py() or 1.0
                assert diff <= 1e-9 * max(scale, 1.0), f"{name}.{col} differs by {diff}"
            else:
                assert x.cast(pa.string()).equals(y.cast(pa.string())) if pa.types.is_large_string(y.type) \
                    else x.equals(y), f"{name}.{col}"


# ---------------- schema drift ----------------

def _write_variant(src: Path, dst: Path, rename: dict | None = None, retype: dict | None = None,
                   drop: list | None = None, add: dict | None = None) -> None:
    t = pq.read_table(src)
    for old, new in (rename or {}).items():
        t = t.rename_columns([new if n == old else n for n in t.column_names])
    for col, typ in (retype or {}).items():
        t = t.set_column(t.column_names.index(col), col, pc.cast(t[col], typ) if typ != pa.string()
                         else pc.cast(t[col], pa.string()))
    for col in drop or []:
        t = t.drop_columns([col])
    for col, arr in (add or {}).items():
        t = t.append_column(col, arr)
    pq.write_table(t, dst)


def test_schema_contract_levels(tmp_path):
    base = tmp_path / "base.parquet"
    make_raw(base, "2024-03", n=50)
    assert check_schema(base).status == "ok"
    p = tmp_path / "case.parquet"
    _write_variant(base, p, rename={"Airport_fee": "airport_fee"})
    assert check_schema(p).status == "warn"
    p = tmp_path / "extra.parquet"
    _write_variant(base, p, add={"cbd_congestion_fee": pa.array([0.0] * pq.read_metadata(base).num_rows)})
    c = check_schema(p)
    assert c.status == "warn" and "cbd_congestion_fee" in c.warnings[0]
    p = tmp_path / "noopt.parquet"
    _write_variant(base, p, drop=["Airport_fee"])
    assert check_schema(p).status == "warn"
    p = tmp_path / "missing.parquet"
    _write_variant(base, p, rename={"fare_amount": "fare"})
    c = check_schema(p)
    assert c.status == "fail" and any("fare_amount" in x for x in c.problems)
    p = tmp_path / "retyped.parquet"
    _write_variant(base, p, retype={"trip_distance": pa.string()})
    c = check_schema(p)
    assert c.status == "fail" and any("trip_distance" in x for x in c.problems)


@pytest.mark.parametrize("engine", ENGINES)
def test_drifted_month_is_rejected_and_good_month_still_processes(lake, engine):
    make_raw(C.RAW_DIR / "yellow_tripdata_2024-03.parquet", "2024-03", n=200)
    make_raw(C.RAW_DIR / "yellow_tripdata_2024-04.parquet", "2024-04", n=200, seed=3)
    _write_variant(C.RAW_DIR / "yellow_tripdata_2024-04.parquet", C.RAW_DIR / "yellow_tripdata_2024-04.parquet",
                   rename={"tip_amount": "tip"})
    with pytest.raises(stages.SchemaDrift):
        stages.run_month(engine, "2024-04", stages.STAGES)
    assert not list(stages.part_dir(C.BRONZE_DIR, "2024-04").glob("*")), "drifted month must not reach bronze"
    rep = json.loads((C.DQ_DIR / "dq_2024-04.json").read_text())
    assert rep["status"] == "rejected_schema_drift" and rep["schema"]["problems"]
    stages.run_month(engine, "2024-03", stages.STAGES)       # an unaffected month is fine
    assert list(stages.part_dir(C.GOLD_DIR, "2024-03", "daily_zone_metrics").glob("*.parquet"))


def test_engine_error_fails_the_month_not_the_backfill(lake, monkeypatch):
    """An unexpected engine error (for example out of memory) must give exit code 2 and let other months run."""
    from pipeline import cli

    make_raw(C.RAW_DIR / "yellow_tripdata_2024-03.parquet", "2024-03", n=100)
    make_raw(C.RAW_DIR / "yellow_tripdata_2024-04.parquet", "2024-04", n=100, seed=3)
    real = stages.run_month

    def flaky(engine, month, *a, **kw):
        if month == "2024-03":
            raise MemoryError("simulated out of memory")
        return real(engine, month, *a, **kw)

    monkeypatch.setattr(cli, "run_month", flaky)
    args = cli.argparse.Namespace(months="2024-03,2024-04", stages=None, engine="duckdb", raw_dir=None, metrics_out=None)
    assert cli.cmd_run(args) == 2
    assert list(stages.part_dir(C.GOLD_DIR, "2024-04", "daily_zone_metrics").glob("*.parquet"))


def test_missing_file_is_a_clear_error(lake):
    with pytest.raises(FileNotFoundError, match="has not arrived"):
        stages.run_month("duckdb", "2024-07", stages.STAGES)
