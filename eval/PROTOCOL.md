# Benchmark protocol (written 2026-12-13, before any benchmark run was made)

This file fixes how the pipeline is measured. It was written after the pipeline code worked on small checks
(one month, engine parity) and before the first benchmark run. Nothing below was changed after seeing results.
If something has to change, it is added at the bottom as a dated amendment, not edited in place.
The date above is written in this file. The public git history starts at publication, so git cannot show that this file came first.

## Question
What does this pipeline cost to run, and will it hold at 10x the data?

## Data
NYC TLC Yellow Taxi trip records, calendar year 2024, 12 monthly Parquet files, 41,169,720 rows,
693 MB including the zone lookup. Public source: the official TLC CloudFront links in `pipeline/fetch.py`.

## What is measured
For each stage (bronze, silver, gold) separately:
- wall-clock seconds inside the stage (interpreter start-up and imports excluded, reported separately)
- peak working set of the stage process in MB (OS peak, Windows `PeakWorkingSetSize` via psutil). It includes about
  100-200 MB for the imported libraries
- bytes the process asked the OS to read and write (psutil io counters), and input/output file sizes
- rows in and out

## Design
- Engines: DuckDB (primary) and Polars (comparison). Both get 4 threads. DuckDB gets a 3 GB memory limit.
- Sizes: the first 1, 3, 6 and 12 months of 2024.
- Repetitions: 3 per cell. The reported number is the median. Min and max are kept in the results.
- Every stage runs in a fresh Python process, so the peak memory of one stage cannot hide in another.
- Every repetition starts from an empty lake (bronze, silver, gold rebuilt from the raw files).
- Raw files are read from local SSD. The OS file cache is warm after the first repetition. Cold-cache and
  network-storage behaviour is not measured and is called out as a limit.
- The two engines are run interleaved (engine A, engine B, next size) to spread any drift in background load.
- A memory guard aborts any stage process above 6,000 MB (the PC is shared). An abort is a recorded result.
- Stress test: the silver stage over all 12 months as ONE partition (what an unpartitioned job does), 1 run per engine.

## Correctness gates (must hold before any speed number is quoted)
- Both engines produce the same row counts for silver and quarantine, byte-equal silver and quarantine data,
  and gold equal within 1e-9 relative (tests/test_pipeline.py::test_engines_agree).
- Re-running a month produces byte-identical output (test_rerun_is_idempotent).
- For every month, rows in = rows in silver + rows quarantined.

## What is NOT claimed
- Cloud numbers are estimates built from list prices and stated assumptions. They are never measured.
- Results are for this PC (8 logical CPUs, 4 used), warm cache, local SSD.

## Data-quality alert thresholds
Set from the first full DuckDB run over 2024 (quarantine rate 2.8% to 4.1% per month): warn above 6%, fail above 15%.
This is an operational alert setting, not a tuned model parameter, and is documented in the runbook.

## Amendments (dated, added after the runs)

- 2026-12-13, after the scaling run: repetition 1 of the DuckDB 12-month cell (78.1 s in total against 51.6 s and 50.8 s
  for repetitions 2 and 3) and repetition 1 of the Polars 12-month cell (26.3 s against 19.0 s and 18.3 s) ran while the
  author was also doing web lookups for the price list on the same PC. They are kept in `results/bench/20261213-055850/raw.jsonl`
  and are the reason the median is reported and not the mean. Nothing was re-run or dropped.
- 2026-12-13: the stress test of the silver stage over all 12 months as one partition was run once per engine, after the
  scaling run, on the idle PC. Polars was stopped by the 6,000 MB guard (2.1 s in). That is the recorded result.
- 2026-12-13: during the first DuckDB-versus-Polars parity check, Polars gold floats differed from DuckDB in the last bit
  (Polars divides by a constant using a reciprocal). The engine parity gate was therefore written as exact for integers,
  strings and dates and 1e-9 relative for floats. This was decided before any benchmark run.

- 2026-12-14, after an outside read of the 13 December results. The Polars result in the stress test came from `polars_engine.py`,
  which loads the whole silver input into memory before it filters (`df = lf.collect()`). That is a property of this code and not of
  Polars. Nothing from 13 December was changed or deleted. These were added:
  - A new engine `polars_lazy` (`pipeline/engines/polars_lazy_engine.py`) with a streaming silver stage. The original `polars` engine is kept
    and is called eager in the README. Tests require all three engines to give the same outputs.
  - Three attempts at the lazy stress test, all kept. `results/bench/stress-20261214-045410/` (two sinks in one query and the window dedup)
    and `stress-20261214-045630/` (hash-first dedup, but the second step not streamed) were both stopped by a 4,000 MB guard, after 1.6 s
    and 2.6 s. `results/bench/stress-20261214-050155/` is the final version and completed. `results/bench/20261214-045042/` is a monthly scaling run of
    the first lazy version, kept for the record. The final lazy scaling run is `results/bench/20261214-045717/`.
  - The memory guard for the lazy runs was 4,000 MB and not 6,000 MB, because other jobs were using the PC. The lazy runs were therefore made
    under different conditions from the first run. To compare speed fairly, `results/bench/20261214-050224/` runs all three engines together at
    12 months, 3 repetitions, interleaved, on the same busy PC.
  - `results/bench/memory-20261214-051336/`: DuckDB over 24 months (2023 and 2024) in one process, memory after each month, to test the claim
    that memory stays flat. 2023 files come from the same public source. This run used the code that closes each DuckDB connection after a stage,
    which the first DuckDB benchmark did not.
  - The peak memory reading was corrected for Linux and macOS (it read the memory at the end of the stage there). Windows results are unchanged,
    because they used the OS peak already.
  - `results/cost_model_rev2.md` adds the serverless idle time range (60, 300, 600 s), because the 60 s assumption had no source and decides
    whether the headline "under $0.15 in every option" holds. It does not.
  - `results/dq/dollars_by_rule.md` sizes the money in quarantine.
  Nothing else in the protocol changed. The runs used 3 repetitions and the median rule again.
