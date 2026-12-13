# What does this pipeline cost, and will it hold at 10x?

**Personal demonstration project.** A year of NYC taxi trips (41.2 million rows) goes through bronze, silver and gold in 52 seconds with DuckDB (19 seconds with Polars) at 2.2 GB of memory on one PC. Cut by month, it stays flat at that memory. The same job run as one unpartitioned pass needed 3.7 GB with DuckDB, and Polars was stopped at the 6 GB limit. Estimated cloud cost for the full year is under $0.15 in every option, and under $1 at 10x data.

## The decision

A data team runs a monthly batch job over a large public trip dataset. Two questions come up before volume grows. What does one run cost, and on which kind of platform: a single VM, a serverless SQL warehouse or a Spark cluster? And at what size would the current design stop working? This project builds the pipeline with the failure cases in mind, measures it, and turns the measurements into a cost estimate and a list of triggers for moving to a bigger platform.

## Data

- **Source:** NYC Taxi and Limousine Commission, Yellow Taxi Trip Records, calendar year 2024, plus the taxi zone lookup. Official files at `https://d37ci6vzurychx.cloudfront.net/trip-data/`, public, published under NYC Open Data terms.
- **Size:** 12 monthly Parquet files, 41,169,720 rows, 693 MB. A row is one taxi trip (timestamps, zones, distance, fare, tip, payment type).
- **Fetch:** `python -m pipeline.fetch` resumes partial downloads, checks the size against the server and writes a sha256 manifest to `data/raw/manifest.json`. Raw data is not committed.

## Approach

- **Bronze:** the raw file with canonical column names, a row id and the source file name. A schema check on the Parquet footer runs first (see the runbook for the rules). A drifted month is rejected before any data is read.
- **Silver:** typed columns, money in integer cents, deduplicated. Eleven rules decide which rows are kept. A row that fails any rule goes to `quarantine/` with its full original values, a primary reason and every reason that applies. Nothing is dropped silently. The pipeline refuses to publish a month if rows in do not equal silver plus quarantine.
- **Gold:** `daily_zone_metrics` (trips, revenue, average fare per mile, tip rate on card trips, p50 and p90 trip duration, by pickup day and zone) and `hourly_demand` (by day, hour and borough).
- **Partitions:** `month=YYYY-MM` in every layer. Re-running a month builds the new partition in a temp folder and swaps it in, so re-runs are idempotent and touch only that month. Tests check that two runs give byte-identical files.
- **Two engines, same outputs:** DuckDB (primary, SQL) and Polars (comparison). A test checks they agree exactly on bronze, silver and quarantine and within 1e-9 on gold floats.
- **Why not a bigger platform:** see `docs/DECISIONS.md`. The short version is that this data fits on one machine, and the document lists the numbers at which that stops being true.

![Architecture](docs/architecture.png)

## Measurement protocol

Written before the first benchmark run, in `eval/PROTOCOL.md` (amendments are dated at the bottom).

- Sizes 1, 3, 6 and 12 months (the first N months of 2024). Both engines, 4 threads each, DuckDB memory limit 3 GB.
- 3 repetitions per cell, the median is reported. Every stage of every repetition runs in its own fresh Python process, so memory is attributable to the stage. Every repetition rebuilds the lake from the raw files.
- Measured per stage: seconds inside the stage, peak working set of the process (includes about 100 to 200 MB of imported libraries), bytes read from the OS, input and output file sizes.
- Hardware: this Windows PC, 8 logical CPUs, local SSD, warm OS file cache after the first repetition. DuckDB 2.0.1, Polars 2.2.0, Python 3.11.9.
- A memory guard stops any stage above 6,000 MB because the PC is shared.

## Results (measured on this PC)

### Scaling, both engines

Median of 3. Total is bronze plus silver plus gold. Raw numbers are in `results/bench/20261213-055850/`.

| months | rows | DuckDB seconds | DuckDB peak memory | Polars seconds | Polars peak memory | Polars vs DuckDB |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,964,624 | 3.2 | 1.62 GB | 1.2 | 1.83 GB | 2.7x faster |
| 3 | 9,554,778 | 11.1 | 2.03 GB | 3.8 | 2.18 GB | 2.9x faster |
| 6 | 20,332,093 | 25.3 | 2.04 GB | 9.9 | 2.33 GB | 2.6x faster |
| 12 | 41,169,720 | 51.7 | 2.16 GB | 19.4 | 2.35 GB | 2.7x faster |

Both engines scale in a straight line (straight-line fit R squared 0.9999 for DuckDB and 0.9979 for Polars). Memory is flat because months are processed one at a time.

![Scaling curve](docs/scaling_curve.png)

### Stage detail at 12 months

| engine | stage | seconds | peak memory | input MB | MB read from OS | output MB |
|---|---|---:|---:|---:|---:|---:|
| DuckDB | bronze | 12.2 | 1.95 GB | 693 | 695 | 670 |
| DuckDB | silver | 37.1 | 2.16 GB | 670 | 669 | 734 (silver + quarantine) |
| DuckDB | gold | 2.4 | 0.23 GB | 708 | 530 | 3 |
| Polars | bronze | 4.3 | 1.06 GB | 693 | 693 | 860 |
| Polars | silver | 12.8 | 2.35 GB | 860 | 860 | 832 (silver + quarantine) |
| Polars | gold | 2.4 | 1.66 GB | 802 | 644 | 3 |

Input MB is the size of the files the stage opens. MB read is what the process asked the OS to read. Gold reads fewer bytes than the file size because both engines read only the columns they need. Polars writes larger bronze files than DuckDB because it compresses less, not because of different content.

### Partitioned by month against one unpartitioned pass (the baseline)

The naive version of this job reads the whole year in one go. The silver stage was run both ways, once each, on the idle PC.

| silver stage, 12 months | seconds | peak memory |
|---|---:|---:|
| DuckDB, by month (ours) | 37.1 | 2.16 GB |
| DuckDB, all 12 months as one partition | 47.9 | 3.69 GB (22.6 GB read and 30.6 GB written through temp spill files) |
| Polars, by month (ours) | 12.8 | 2.35 GB |
| Polars, all 12 months as one partition | stopped by the 6 GB guard after 2.1 s | more than 6.0 GB |

The one-partition run is also about 11x the size of the largest single month (3.83M rows), so it is the closest measured proxy for "each month gets 10x bigger". The unpartitioned DuckDB run quarantines 1,451,554 rows against 1,451,913 for the 12 monthly runs. The 359 difference is real: an unpartitioned job cannot enforce "pickup must fall in this file's month" and can deduplicate across files.

![Peak memory](docs/peak_memory.png)

### Data quality

Every month reconciles (rows in = silver + quarantine). 1,451,913 of 41,169,720 rows (3.53%) were quarantined, between 2.82% and 4.08% per month. Two rules account for 99.7% of them. Per month reports are in `results/dq/`.

![Quarantine reasons](docs/dq_quarantine.png)

Negative amounts and zero distance with a fare look like refunds, disputes and cancelled trips, which are business events, so they are quarantined and not deleted. See `docs/DECISIONS.md`.

### Checks

`python -m pytest` runs 21 tests, all passing at the last run:

- each data-quality rule on tiny synthetic frames, for both engines, including the boundaries that must be kept (passenger count 0 or null, a trip of exactly 24 hours)
- idempotency: run twice, identical bytes, for both engines
- re-running one month changes only that month's files
- gold tables match their schema and the invariants (trip counts equal silver rows, dates inside the month)
- both engines produce the same outputs
- schema drift: missing column, retyped column, case change, extra column, missing optional column
- a drifted month is rejected and an unaffected month still processes

The drift simulation on real data is in `results/drift_demo.md`: two drifted months rejected, one late month reported as missing, two months completed, exit code 2.

## Cost: ESTIMATES, not measurements

No cloud job was run. These figures take the measured DuckDB runtimes above, multiply them by stated guesses, and apply public list prices looked up on 2026-12-13 (US East, on-demand, no discounts). The full method, every assumption and every source link are in `results/cost_model.md` and the prices with their URLs are in `results/pricing/prices.json`. Read the low to high range as the answer.

| ESTIMATE, USD | one monthly run (3.4M rows) | full year today (41.2M rows) | full year at 10x (412M rows) |
|---|---:|---:|---:|
| a) single VM, DuckDB (m8g.xlarge, 4 vCPU 16 GiB) | $0.0062 to $0.0065 | $0.0086 to $0.0124 | $0.0321 to $0.0712 |
| b) serverless SQL warehouse (Databricks 2X-Small, 4 DBU/h at $0.70) | $0.0483 to $0.0534 | $0.0668 to $0.1270 | $0.2502 to $0.8607 |
| c) Spark cluster (EMR on EC2, 3 x m8g.xlarge) | $0.1128 to $0.1146 | $0.1190 to $0.1412 | $0.1807 to $0.4058 |

What drives the estimates:

- The runtime multipliers (VM 1.0 to 2.5x, serverless 0.5 to 2.0x, Spark 0.7 to 3.0x of the measured DuckDB time) are guesses with a stated reason each, not benchmarks.
- The Spark row is dominated by an assumed 10 minute cluster start, which is billed. The serverless row is dominated by the DBU price. At this size the fixed overheads matter more than the processing.
- A pay-per-byte cross-check (BigQuery on-demand at $6.25 per TiB, bytes from standard column widths) gives about $0.07 for the year before its free tier, and about $0.69 at 10x.
- Storage for the 1.4 GB lake on S3 Standard would be about $0.03 per month.
- Not included: data transfer, requests, orchestration, monitoring and the engineer's time, which are the larger costs in practice.

## 10x projection

Method and assumptions are in `results/cost_model.md`. Two meanings of "10x":

- **Ten times more months (more history).** Runtime from the straight-line fit is 8.7 minutes for DuckDB and 3.3 minutes for Polars on this PC for 412M rows. Memory stays at the by-month peak, because months are independent. This is covered by the measured 1, 3, 6 and 12 month runs.
- **Each partition ten times bigger.** Runtime is the same. Memory is the problem: the measured one-partition run shows DuckDB at 3.7 GB with heavy spill, and Polars not fitting in 6 GB. This is why the design partitions, and why `docs/DECISIONS.md` sets a trigger for moving to finer partitions or a distributed engine.

At the measured 800,000 rows per second a one hour window holds about 2.9 billion rows on this PC, so a 10x year is nowhere near a runtime problem. The triggers I would use to move to Spark or Databricks are in `docs/DECISIONS.md`. They are my thresholds derived from these measurements, not measured on Spark.

## What I would do in production

- **Owners.** Data engineering owns the pipeline and its alerts. A named owner on the consumer side owns the quarantine rules, because they are business rules (is a negative fare a refund or an error).
- **Monitoring.** Alerts are listed in `docs/RUNBOOK.md`. Exit codes, schema status, quarantine rate (warn above 6%, fail above 15%, set from 2024's 2.8 to 4.1% range), reconciliation, freshness, volume drift, runtime and memory. The first four are implemented as events and exit codes. The rest are definitions to wire into a scheduler.
- **Failure handling.** Late, re-delivered and drifted files each have a documented path (runbook). The schema check turns silent breakage into a rejected month and an alert.
- **Rule changes.** Changing a rule means re-running the affected months. The idempotent publish makes that safe, and the quarantine table makes the effect of a change visible.
- **Platform.** Object storage with a table format (Delta or Iceberg), a scheduler with retries, and metrics shipped to monitoring. The code would not change shape. See "What changes at 100x" in `docs/DECISIONS.md`.
- **Cost control.** The compute is cheap. Watch the fixed costs (cluster start, idle warehouses) and the number of pipelines, not the row count.

## Honest limits

- All timings are from one Windows PC with a local SSD and a warm file cache. Cold cache and object storage were not measured, and object storage would be slower.
- Repetition 1 of the 12 month cells ran while the PC was doing other work and is 40 to 50% slower than repetitions 2 and 3 (see the amendment in `eval/PROTOCOL.md`). Medians absorb it, the bands on the chart show it.
- Peak memory is the process working set at the OS level. It includes the Python and library baseline. DuckDB's number also includes memory it keeps for caching.
- DuckDB's connection is created per stage and not closed explicitly. The silver stage's time per million rows creeps up slightly across a long run (about 0.7 s in the 1 month cell, about 0.9 s in the 12 month cell). I did not investigate or fix this after the protocol was fixed.
- Every cloud number is an estimate with guessed multipliers. The DBU per hour sizes come from the Azure Databricks docs page because the AWS page could not be read, and the DBU price from the Databricks pricing page default view.
- The rules and thresholds were written by looking at the 2024 data, with no separate holdout year. The 3.53% quarantine rate describes this data and these rules, it is not an accuracy figure.
- Polars gold floats differ from DuckDB in the last bit (about 1e-11 on values near 1e6) because Polars divides by a constant using a reciprocal. Silver and quarantine are byte-equal across engines.
- Publishing is per partition and per layer, not one transaction across layers. A crash between silver and gold leaves gold behind until the month is re-run.
- Only 2024 was tested. Later files add columns (the schema check would warn and continue), which was simulated, not run on real later files.

## How to run

```
python -m venv .venv
.venv\Scripts\activate
pip install --use-feature=truststore -r requirements.txt   # truststore is only needed behind TLS-inspecting antivirus
python -m pipeline.fetch --months 2024-01..2024-12         # about 693 MB, resumable
python -m pipeline run --months 2024-01..2024-12 --engine duckdb      # or --engine polars
python -m pipeline dq-summary                              # results/dq/summary.md
python -m pytest                                           # 21 tests, under 20 seconds
python scripts/drift_demo.py                               # schema drift and late file simulation
python -m pipeline.bench scaling --reps 3                  # about 10 minutes, run on an idle PC
python -m pipeline.bench stress
python -m pipeline.charts --bench results/bench/<ts> --stress results/bench/stress-<ts>
python -m pipeline.costmodel --bench results/bench/<ts> --stress results/bench/stress-<ts>
```

- **Runtime:** 52 s for the 12 month pipeline with DuckDB, 19 s with Polars, on this PC. The full scaling benchmark takes about 10 minutes.
- **Disk:** about 0.7 GB raw plus 1.4 GB for the lake.
- **API cost:** none. No LLM is used. The only paid-service lookups were the public price pages.
- **Files:** `pipeline/` (code), `tests/`, `eval/PROTOCOL.md`, `results/` (benchmarks, DQ reports, cost model, drift demo, never overwritten), `docs/` (images, `DECISIONS.md`, `RUNBOOK.md`).
