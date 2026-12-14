# Runbook

Who this is for: whoever is on call for the monthly taxi pipeline. Every command is run from the project folder
with the project `.venv` active (`.venv\Scripts\activate` on Windows, `source .venv/bin/activate` on macOS and Linux).

## Normal operation

| Task | Command |
|---|---|
| Download the files (resumes, records size and sha256, warns if a file differs from `results/raw_sha256.json`) | `python -m pipeline.fetch --months 2024-01..2024-12` |
| Run everything for some months | `python -m pipeline run --months 2024-01..2024-12 --engine duckdb` |
| Run one stage only | `python -m pipeline run --months 2024-03 --stages silver,gold` |
| See what exists per layer, and whether a raw file changed since it was loaded | `python -m pipeline status` |
| Roll the per-month quality reports into one table | `python -m pipeline dq-summary` |

Exit code 0 means every requested month finished. Exit code 2 means at least one month was rejected, skipped or failed
with an engine error such as running out of memory (the other months are still processed). An orchestrator should alert on a non-zero exit code.

Logs are JSON lines on stderr and in `results/logs/pipeline.jsonl`. Useful events:
`schema_check`, `stage_start`, `stage_end` (carries seconds, peak memory, rows, bytes), `dq_alert`,
`month_rejected`, `month_skipped`, `month_failed`, `run_end`.

## Backfill

1. Fetch the months you need. `fetch` skips files that already match the published size and resumes partial downloads.
2. Run `python -m pipeline run --months <range> --engine duckdb`. Months are processed one at a time, so memory use does
   not grow with the range. A 12 month backfill takes about as long as 12 monthly runs, see the README for measured numbers.
3. Check `results/dq/dq_<month>.json` for each month, or `python -m pipeline dq-summary` for the whole range.
4. A backfill can be stopped and restarted at any point. Each partition is built in a temp folder and swapped in, and
   the old one is deleted only after the swap, so no partition is ever half written. Layers are published one after
   another (silver and quarantine, then gold), so a crash can leave a month with silver but old or no gold. Re-run
   that month to repair it (idempotent). This is the same limit as in the README.

## Re-running a month (idempotent)

Re-running a month replaces exactly that month in bronze, silver, quarantine and gold, and touches nothing else.
Running it twice gives byte-identical files. This is tested (`tests/test_pipeline.py::test_rerun_is_idempotent` and
`test_rerun_replaces_only_its_own_partition`). Use it for corrections, rule changes and re-deliveries.

## A file arrives late

- `python -m pipeline run` reports the month as `month_skipped` with reason `missing_input` and exits with code 2.
  The other months are not affected.
- When the file lands, run `fetch` for that month and then `run --months <that month>`.
- Downstream gold for the late month does not exist until then. Dashboards must treat a missing month as "not yet
  available", not as zero. Gold tables carry `pickup_date`, so a consumer can tell which days are present.
- Alert suggestion: if a month's file is not present by the 10th of the following month, page the owner of the source.

## A file is re-delivered with different content

`python -m pipeline status` compares the sha256 of the raw file to the one recorded when bronze was built and prints
`STALE` for any month that changed. Re-run that month. The idempotent publish swaps in the corrected partitions.

## Schema drift

The raw schema is checked from the Parquet footer before any data is read (milliseconds). Policy:

| Change | Result |
|---|---|
| A required column is missing or renamed | month REJECTED, nothing written to bronze, DQ report status `rejected_schema_drift` |
| A column changes type family (number to text, timestamp to text) | month REJECTED |
| A column changes case (`Airport_fee` to `airport_fee`) | mapped, WARN in the log and the DQ report |
| An optional column is absent (`congestion_surcharge`, `airport_fee`) | filled with NULL, WARN |
| A new unknown column appears | ignored, listed in the WARN |

Simulated end to end in `results/drift_demo.md` (`python scripts/drift_demo.py`): two drifted months are rejected, a
missing month is reported, and the healthy months complete. Fixing a rejected month means updating the column mapping in
`pipeline/schema.py` (one line per column), adding a test, and re-running the month.

## Alerts I would set

| Alert | Condition | Why |
|---|---|---|
| Run failed | exit code non-zero, or `month_rejected` / `month_failed` event | something did not load |
| Schema drift | any `schema_check` with status `fail` | source changed, needs a human |
| Quarantine rate warn | above 6% of a month's rows (normal range in 2024 was 2.8% to 4.1%) | a rule or the source changed |
| Quarantine rate fail | above 15% | the month is probably unusable |
| Reconciliation | rows in is not silver + quarantine (the stage raises, and the report says FAIL) | rows lost or created |
| Volume drift | rows in differs more than 30% from the median of the last 6 months | partial file or double delivery (not coded, needs history in a store) |
| Runtime | a stage takes more than 3x its median in `results/logs` | resource problem or data growth |
| Peak memory | a stage above 60% of the machine memory | time to partition finer or change the box, see DECISIONS.md |
| Freshness | no gold partition for last month by the 10th | the late-file case |

The first four rows are implemented as log events and exit codes. The volume, runtime, memory and freshness checks are
alert definitions to wire into a scheduler or monitoring system, they are not coded here.

## Failure modes and what to do

| Symptom | Likely cause | Action |
|---|---|---|
| `schema_check` fail | upstream renamed or retyped a column | read `problems` in the log, update the mapping, add a test, re-run the month |
| Quarantine rate jumps | new kind of bad data, or a rule too strict for a new payment type | open `data/lake/quarantine/month=*/`, group by `reason_primary`, decide whether to change the rule |
| `ValidationError ... != in` | row counts do not reconcile | do not publish, investigate, the stage did not swap its partition |
| Out of memory (`month_failed`, reason `engine_error`) | partition too large for the box | run fewer threads (`PIPELINE_THREADS`), lower `PIPELINE_DUCKDB_MEMORY` so DuckDB spills, or move to the next size of VM, see DECISIONS.md |
| Leftover `data/lake/_tmp/*` | a run was killed | safe to delete, nothing is read from there |
| Disk full | spill files and temp partitions | free space, re-run the month |

## Reproducing the benchmark

```
python -m pipeline.bench scaling --reps 3
python -m pipeline.bench stress
python -m pipeline.bench scaling --reps 3 --engines polars_lazy --limit-mb 4000   # lazy Polars, new folder
python -m pipeline.bench stress --engines polars_lazy --limit-mb 4000
python -m pipeline.bench memory --months 2023-01..2024-12 --engine duckdb --limit-mb 4000
python -m pipeline.charts --bench results/bench/<ts> --stress results/bench/stress-<ts>
python -m pipeline.costmodel --bench results/bench/<ts> --stress results/bench/stress-<ts>
```

Run these when the machine is otherwise idle. Peak memory is read from the OS on Windows (`peak_wset`), Linux and macOS
(`getrusage`, with the unit handled per OS), and is never lower than the 20 Hz sampled peak. Each run is written to a new timestamped folder and never overwrites an old one.
