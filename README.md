# What does this pipeline cost, and will it hold at 10x?

**Personal demonstration project.** A year of NYC taxi trips (41.2 million rows) goes through bronze, silver and gold in 52 seconds with DuckDB at 2.2 GB of memory on one PC. Cut by month, memory rises only from 1.6 GB (1 month) to 2.2 GB (12 months). Run as one unpartitioned pass, DuckDB needed 3.7 GB and a lazy Polars version 3.1 GB. A first, eager Polars version was stopped at the 6 GB limit, and that was a fault of my code and not of Polars. Estimated cloud cost is under $0.50 per monthly run and under $0.55 for the full year in every option, and under $1.30 at 10x data.

## The decision

A data team runs a monthly batch job over a large public trip dataset. Two questions come up before volume grows. What does one run cost, and on which kind of platform: a single VM, a serverless SQL warehouse or a Spark cluster? And at what size would the current design stop working? This project builds the pipeline with the failure cases in mind, measures it, and turns the measurements into a cost estimate and a list of triggers for moving to a bigger platform.

## Recommendation

- **Run the monthly job with DuckDB on one VM, partitioned by month.** ESTIMATE: $0.0062 to $0.0065 per monthly run and $0.0086 to $0.0124 for the full-year backfill (`results/cost_model_rev2.md`). A serverless SQL warehouse is $0.05 to $0.47 per monthly run depending on idle time, and a Spark cluster is about $0.11.
- **Engine by data size.** Up to about 40M rows in one run both engines work. Lazy Polars was faster here (31 s against 106 s for 12 months in a paired run on the same busy PC) and used less memory by month, so choose it if runtime ever matters. DuckDB is the safer default because it spills to disk. Lazy Polars has no spill and needed 3.1 GB for 41M rows in one partition, which is about 76 bytes per row at most, so a 4 GB budget stops it near 50M rows (a straight-line extrapolation, not measured).
- **Effort.** One engineer owns it, and the runbook and exit codes are the interface. Compute is not the cost. At the highest estimates a year of monthly runs costs at most $5.68 in any option. Setting an engineer hour at an assumed $50 (replace with your own rate), one hour pays for 9 years of monthly runs on the most expensive of them.
- **Revisit** (thresholds are my judgement, see `docs/DECISIONS.md`) if one partition grows above about 200M rows, if a full rebuild no longer fits its time window, if the job needs MERGE, several writers or row level access control, or if a measured cloud run differs from the estimates here.

## Data

- **Source:** NYC Taxi and Limousine Commission, Yellow Taxi Trip Records, calendar year 2024, plus the taxi zone lookup. Official files at `https://d37ci6vzurychx.cloudfront.net/trip-data/`, public, published under NYC Open Data terms.
- **Size:** 12 monthly Parquet files, 41,169,720 rows, 693 MB. A row is one taxi trip (timestamps, zones, distance, fare, tip, payment type).
- **Fetch:** `python -m pipeline.fetch` resumes partial downloads, checks the size against the server, writes a sha256 manifest to `data/raw/manifest.json` and warns if a file differs from the hashes in `results/raw_sha256.json` (the files the results were built from). Raw data is not committed.

## Approach

- **Bronze:** the raw file with canonical column names, a row id and the source file name. A schema check on the Parquet footer runs first (see the runbook for the rules). A drifted month is rejected before any data is read.
- **Silver:** typed columns, money in integer cents, deduplicated. Eleven rules decide which rows are kept. A row that fails any rule goes to `quarantine/` with its full original values, a primary reason and every reason that applies. Nothing is dropped silently. The pipeline refuses to publish a month if rows in do not equal silver plus quarantine.
- **Gold:** `daily_zone_metrics` (trips, revenue, average fare per mile, tip rate on card trips, p50 and p90 trip duration, by pickup day and zone) and `hourly_demand` (by day, hour and borough).
- **Partitions:** `month=YYYY-MM` in every layer. Re-running a month builds the new partition in a temp folder and swaps it in, so re-runs are idempotent and touch only that month. Tests check that two runs give byte-identical files.
- **Three engines, same outputs:** DuckDB (primary, SQL), eager Polars (the first comparison) and lazy Polars (a streaming rewrite of the silver stage). A test checks they agree exactly on bronze, silver and quarantine and within 1e-9 on gold floats.
- **Why not a bigger platform:** see `docs/DECISIONS.md`. The short version is that this data fits on one machine, and the document lists the numbers at which that stops being true.

![Architecture](docs/architecture.png)

## Measurement protocol

Written before the first benchmark run, in `eval/PROTOCOL.md` (amendments are dated at the bottom, including the 14 December re-runs). The protocol file carries its own date, and the public git history starts at publication, so git cannot show the order. The dated amendments are the record.

- Sizes 1, 3, 6 and 12 months (the first N months of 2024). Both engines, 4 threads each, DuckDB memory limit 3 GB.
- 3 repetitions per cell, the median is reported. Every stage of every repetition runs in its own fresh Python process, so memory is attributable to the stage. Every repetition rebuilds the lake from the raw files.
- Measured per stage: seconds inside the stage, peak working set of the process (includes about 100 to 200 MB of imported libraries), bytes read from the OS, input and output file sizes.
- Hardware: this Windows PC, 8 logical CPUs, local SSD, warm OS file cache after the first repetition. DuckDB 2.0.1, Polars 2.2.0, Python 3.11.9.
- A memory guard stops any stage above 6,000 MB because the PC is shared. The lazy Polars runs on 14 December used a 4,000 MB guard because other jobs were using the PC.
- Three engines. `duckdb`, `polars` (the first version, which loads each partition fully before it filters, called eager here) and `polars_lazy` (a streaming rewrite of the silver stage added on 14 December). The 13 December results were made before the lazy engine existed and are kept unchanged.

## Results (measured on this PC)

### Scaling, three engines

Median of 3. Total is bronze plus silver plus gold. Peak memory is the highest of the three stage medians. Raw numbers are in `results/bench/20261213-055850/` (DuckDB, eager Polars, quiet PC) and `results/bench/20261214-045717/` (lazy Polars, later, with other jobs using the PC).

| months | rows | DuckDB seconds | DuckDB peak | eager Polars seconds | eager Polars peak | lazy Polars seconds | lazy Polars peak |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,964,624 | 3.2 | 1.62 GB | 1.2 | 1.83 GB | 1.9 | 0.86 GB |
| 3 | 9,554,778 | 11.1 | 2.03 GB | 3.8 | 2.18 GB | 6.0 | 1.33 GB |
| 6 | 20,332,093 | 25.3 | 2.04 GB | 9.9 | 2.33 GB | 13.1 | 1.44 GB |
| 12 | 41,169,720 | 51.7 | 2.16 GB | 19.4 | 2.35 GB | 27.8 | 1.63 GB |

The seconds of the lazy column cannot be compared with the other two, because they were not measured under the same conditions. For a fair timing comparison, all three engines were run again together at 12 months, 3 repetitions each, interleaved, while the PC was busy (`results/bench/20261214-050224/`). Everything is slower, the order is what counts.

| 12 months, same busy PC | seconds | peak memory |
|---|---:|---:|
| DuckDB | 106.3 | 2.13 GB |
| eager Polars | 41.3 | 2.31 GB |
| lazy Polars | 31.0 | 1.53 GB |

Runtime grows close to a straight line with rows for every engine (DuckDB about 4.3 s per month of data). The straight-line fit uses only four points, so I use it only to project, not as evidence.

![Scaling curve](docs/scaling_curve.png)

### Memory when the number of months grows

Peak memory rose from 1.62 GB at 1 month to 2.16 GB at 12 months for DuckDB (about 33% more) and from 1.83 to 2.35 GB for eager Polars (about 28% more). It is not flat. Two things explain it. A run's peak is the peak of its largest month, and the 12 month run contains larger months than the 1 month run (Jan 2024 has 2.96M rows, the largest month 3.83M). And there may be a small drift on top.

To check, DuckDB ran 24 months (2023 and 2024) in one process after the change that closes each DuckDB connection (`results/bench/memory-20261214-051336/`). The silver stage peak ranged from 1.62 to 2.27 GB. It follows the row count of the month (correlation 0.82, about 0.5 GB per million rows), and a drift of about 11 MB per month remains after removing that effect. That is a fit on 24 points and only indicative. Nothing was measured beyond 24 months.

### Stage detail at 12 months

| engine | stage | seconds | peak memory | input MB | MB read from OS | output MB |
|---|---|---:|---:|---:|---:|---:|
| DuckDB | bronze | 12.2 | 1.95 GB | 693 | 695 | 670 |
| DuckDB | silver | 37.1 | 2.16 GB | 670 | 669 | 734 (silver + quarantine) |
| DuckDB | gold | 2.4 | 0.23 GB | 708 | 530 | 3 |
| eager Polars | bronze | 4.3 | 1.06 GB | 693 | 693 | 860 |
| eager Polars | silver | 12.8 | 2.35 GB | 860 | 860 | 832 (silver + quarantine) |
| eager Polars | gold | 2.4 | 1.66 GB | 802 | 644 | 3 |
| lazy Polars | bronze | 6.8 | 1.06 GB | 693 | 693 | 860 |
| lazy Polars | silver | 15.1 | 1.35 GB | 860 | 2,672 | 832 (silver + quarantine) |
| lazy Polars | gold | 5.9 | 1.63 GB | 802 | 644 | 3 |

Input MB is the size of the files the stage opens. MB read is what the process asked the OS to read. Gold reads fewer bytes than the file size because the engines read only the columns they need. Lazy Polars reads its silver input about three times (the dedup key, the candidate duplicates, then the rows), so it reads more bytes and uses less memory. Polars writes larger bronze files than DuckDB because it compresses less, not because of different content. The lazy seconds in this table come from the busier run.

### Partitioned by month against one unpartitioned pass (the baseline)

The naive version of this job reads the whole year in one go. The silver stage was run both ways, once each, on the PC (the lazy run was made later on the same PC, with a 4 GB guard).

| silver stage, 12 months | seconds | peak memory |
|---|---:|---:|
| DuckDB, by month | 37.1 | 2.16 GB |
| DuckDB, all 12 months as one partition | 47.9 | 3.69 GB (22.6 GB read and 30.6 GB written through temp spill files) |
| eager Polars, by month | 12.8 | 2.35 GB |
| eager Polars, all 12 months as one partition | stopped by the 6 GB guard after 2.1 s | more than 6.0 GB |
| lazy Polars, by month | 15.1 | 1.35 GB |
| lazy Polars, all 12 months as one partition | 15.9 | 3.14 GB (2.5 GB read, 0.8 GB written) |

The one-partition run is about 11x the size of the largest single month (3.83M rows), so it is the closest measured proxy for "each month gets 10x bigger". Both completed runs quarantine 1,451,554 rows against 1,451,913 for the 12 monthly runs. The 359 difference is real: an unpartitioned job cannot enforce "pickup must fall in this file's month" and can deduplicate across files.

**What the Polars stop really showed.** The first version stopped at 6 GB because `polars_engine.py` collects the whole input into memory before it filters. That is a choice in my code, not a limit of Polars. Making it lazy took more than one change. I used two separate streaming sinks instead of one `collect_all`, replaced the duplicate window over eleven columns by a hash-first check (stream a hash of the key, then run the exact window only on rows whose hash repeats), and ran both steps of that check in the streaming engine. The first attempt (shared sinks, full window) and the second (hash check, but the exact step not streamed) were stopped by the 4 GB guard after 1.6 s and 2.6 s (`results/bench/stress-20261214-045410/` and `stress-20261214-045630/`, kept). I did not isolate which part of the first attempt mattered most. The final version gives the same row counts as DuckDB. Its memory still grows with the rows, about 76 bytes per row at most, and it has no disk spill, so it is limited by RAM in a way DuckDB is not.

![Peak memory](docs/peak_memory.png)

### Data quality

Every month reconciles (rows in = silver + quarantine). 1,451,913 of 41,169,720 rows (3.53%) were quarantined, between 2.82% and 4.08% per month. Two rules account for 99.7% of them. Per month reports are in `results/dq/`.

![Quarantine reasons](docs/dq_quarantine.png)

Negative amounts and zero distance with a fare look like refunds, disputes and cancelled trips, which are business events, so they are quarantined and not deleted. See `docs/DECISIONS.md`.

What this does to the money (`python -m pipeline dq-dollars`, `results/dq/dollars_by_rule.md`). Gold revenue for 2024 is $1,137,207,673.73. The 733,861 NEGATIVE_AMOUNT rows total -$16.69M. If each one reverses a trip that is kept, gold revenue is overstated by up to 1.47%. The data cannot say how many are matched, so this is an upper bound for the owner of the rule to check. The 714,692 ZERO_DISTANCE_WITH_FARE rows carry $24.40M (2.15% of gold revenue) that never reaches gold.

### Checks

`python -m pytest` runs 37 tests, all passing at the last run:

- each data-quality rule on tiny synthetic frames, for all three engines, including the boundaries that must be kept (passenger count 0 or null, a trip of exactly 24 hours)
- idempotency: run twice, identical bytes, for all three engines
- re-running one month changes only that month's files
- gold tables match their schema and the invariants (trip counts equal silver rows, dates inside the month)
- all engines produce the same outputs, and the lazy dedup treats a repeat in a second file as a duplicate and a reused row id as not one
- peak memory is read correctly for Windows, Linux (kilobytes) and macOS (bytes), and is never below the sampled peak
- an unexpected engine error such as running out of memory fails that month with exit code 2 and the other months still run
- schema drift: missing column, retyped column, case change, extra column, missing optional column
- a drifted month is rejected and an unaffected month still processes

The tests use a checked-in copy of the public zone lookup (`tests/fixtures/`), so they run on a clean clone. A GitHub Actions file (`.github/workflows/tests.yml`) runs them on Linux, Windows and macOS. I have not seen that workflow run yet, so the macOS and Linux path is covered by the unit tests above and not by a real run.

The drift simulation on real data is in `results/drift_demo.md`: two drifted months rejected, one late month reported as missing, two months completed, exit code 2.

## Cost: ESTIMATES, not measurements

No cloud job was run. These figures take the measured DuckDB runtimes above, multiply them by stated guesses, and apply public list prices looked up on 2026-12-13 (US East, on-demand, no discounts). The full method, every assumption and every source link are in `results/cost_model_rev2.md` (the first version, `cost_model.md`, is kept) and the prices with their URLs are in `results/pricing/prices.json`. Read the low to high range as the answer.

| ESTIMATE, USD | one monthly run (3.4M rows) | full year today (41.2M rows) | full year at 10x (412M rows) |
|---|---:|---:|---:|
| a) single VM, DuckDB (m8g.xlarge, 4 vCPU 16 GiB) | $0.0062 to $0.0065 | $0.0086 to $0.0124 | $0.0321 to $0.0712 |
| b) serverless SQL warehouse (Databricks 2X-Small, 4 DBU/h at $0.70), 60 s idle | $0.0483 to $0.0534 | $0.0668 to $0.1270 | $0.2502 to $0.8607 |
| b) the same, 600 s idle | $0.4683 to $0.4734 | $0.4868 to $0.5470 | $0.6702 to $1.28 |
| c) Spark cluster (EMR on EC2, 3 x m8g.xlarge) | $0.1128 to $0.1146 | $0.1190 to $0.1412 | $0.1807 to $0.4058 |

The serverless row depends on how long the warehouse idles before it stops. I assumed 60 s at first. The auto-stop time is a setting the owner of the warehouse chooses, and I did not verify the product default, so the table shows 60 s and 600 s, and `results/cost_model_rev2.md` also has 300 s. With a 10 minute idle time the serverless option is the most expensive per monthly run ($0.47 against $0.11 for Spark).

What drives the estimates:

- The runtime multipliers (VM 1.0 to 2.5x, serverless 0.5 to 2.0x, Spark 0.7 to 3.0x of the measured DuckDB time) are guesses with a stated reason each, not benchmarks.
- The Spark row is dominated by an assumed 10 minute cluster start, which is billed. The serverless row is dominated by the DBU price and the idle time. At this size the fixed overheads matter more than the processing.
- A pay-per-byte cross-check (BigQuery on-demand at $6.25 per TiB, bytes from standard column widths) gives about $0.07 for the year before its free tier, and about $0.69 at 10x.
- Storage for the 1.4 GB lake on S3 Standard would be about $0.03 per month.
- Not included: data transfer, requests, orchestration, monitoring and the engineer's time. Against engineer time the compute is small. Twelve monthly runs cost at most $0.08 on a VM, $1.38 on Spark and $5.68 on serverless with 600 s idle. At an assumed $50 per engineer hour (an assumption, not a result), one hour of engineering pays for 9 years of monthly runs even on the serverless option.

## 10x projection

Method and assumptions are in `results/cost_model_rev2.md`. Two meanings of "10x":

- **Ten times more months (more history).** Runtime from the straight-line fit is 8.7 minutes for DuckDB and 3.3 minutes for eager Polars on this PC for 412M rows (lazy Polars 4.7 minutes, from its later and busier run). Memory follows the largest month, plus a small drift of about 11 MB per month seen over 24 months. Nothing was measured beyond 24 months.
- **Each partition ten times bigger.** Runtime is the same. Memory is the problem: the measured one-partition run shows DuckDB at 3.7 GB with heavy spill, lazy Polars at 3.1 GB, and eager Polars not fitting in 6 GB. Both completed runs fit on this PC at 41M rows, so the design does not need to partition for that size. It partitions because it keeps a repair to one month and keeps memory predictable, and `docs/DECISIONS.md` sets a trigger for moving to finer partitions or a distributed engine.

At the measured 800,000 rows per second a one hour window holds about 2.9 billion rows on this PC, so a 10x year is nowhere near a runtime problem. The triggers I would use to move to Spark or Databricks are in `docs/DECISIONS.md`. They are my thresholds derived from these measurements, not measured on Spark.

## What I would do in production

- **Owners.** Data engineering owns the pipeline and its alerts. A named owner on the consumer side owns the quarantine rules, because they are business rules (is a negative fare a refund or an error).
- **Monitoring.** Alerts are listed in `docs/RUNBOOK.md`. Exit codes, schema status, quarantine rate (warn above 6%, fail above 15%, set from 2024's 2.8 to 4.1% range), reconciliation, freshness, volume drift, runtime and memory. The first four are implemented as events and exit codes. The rest are definitions to wire into a scheduler.
- **Failure handling.** Late, re-delivered and drifted files each have a documented path (runbook). The schema check turns silent breakage into a rejected month and an alert.
- **Rule changes.** Changing a rule means re-running the affected months. The idempotent publish makes that safe, and the quarantine table makes the effect of a change visible.
- **Platform.** Object storage with a table format (Delta or Iceberg), a scheduler with retries, and metrics shipped to monitoring. The code would not change shape. See "What changes at 100x" in `docs/DECISIONS.md`.
- **Cost control.** The compute is cheap. Watch the fixed costs (cluster start, how long a warehouse idles before it stops) and the number of pipelines, not the row count.

## Honest limits

- All timings are from one Windows PC with a local SSD and a warm file cache. Cold cache and object storage were not measured, and object storage would be slower.
- Repetition 1 of the 12 month cells ran while the PC was doing other work and is 40 to 50% slower than repetitions 2 and 3 (see the amendment in `eval/PROTOCOL.md`). Medians absorb it, the bands on the chart show it.
- Peak memory is the OS peak of the process (working set on Windows, `getrusage` on Linux and macOS, never below the 20 Hz sampled peak). It includes the Python and library baseline. DuckDB's number also includes memory it keeps for caching. All results here were measured on Windows. The first version of the code read the wrong number on Linux and macOS, which is fixed and tested with units but not yet measured on those systems.
- The first DuckDB benchmark ran before I made each stage close its DuckDB connection. The 24 month run used the closing version. The silver stage's time per million rows crept up slightly across a long run in the first benchmark (about 0.7 s in the 1 month cell, about 0.9 s in the 12 month cell). I did not re-run the four size cells with the closing version.
- The lazy Polars timings were measured later than the others, with other jobs using the PC. The paired 12 month run is the only fair speed comparison across all three engines, and it was also made on a busy PC.
- I did not try every way of making Polars dedupe in bounded memory. The hash-then-window approach is the one that worked.
- Every cloud number is an estimate with guessed multipliers, and the serverless idle time is a range because I did not verify a default. The DBU per hour sizes come from the Azure Databricks docs page because the AWS page could not be read, and the DBU price from the Databricks pricing page default view.
- The rules and thresholds were written by looking at the 2024 data, with no separate holdout year. The 3.53% quarantine rate describes this data and these rules, it is not an accuracy figure.
- Polars gold floats differ from DuckDB in the last bit (about 1e-11 on values near 1e6) because Polars divides by a constant using a reciprocal. Silver and quarantine are byte-equal across engines.
- Publishing is per partition and per layer, not one transaction across layers. A crash between silver and gold leaves gold behind until the month is re-run, and the two renames inside one publish leave a short gap with no partition if the process dies between them.
- Only 2024 was tested. Later files add columns (the schema check would warn and continue), which was simulated, not run on real later files.

## How to run

Python 3.11 (`.python-version`). Windows:

```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

macOS and Linux:

```
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Behind a TLS-inspecting antivirus, current pip (24.2 or newer, on Python 3.10 or newer) should use the system certificate store by default. With older pip, add `--use-feature=truststore`.

The commands below are the same on every system:

```
python -m pipeline.fetch --months 2024-01..2024-12         # about 693 MB, resumable, checks sha256 against results/raw_sha256.json
python -m pipeline run --months 2024-01..2024-12 --engine duckdb      # or --engine polars, --engine polars_lazy
python -m pipeline dq-summary                              # results/dq/summary.md
python -m pipeline dq-dollars                              # results/dq/dollars_by_rule.md
python -m pytest                                           # 37 tests, under 30 seconds
python scripts/drift_demo.py                               # schema drift and late file simulation
python -m pipeline.bench scaling --reps 3                  # about 10 minutes, run on an idle machine
python -m pipeline.bench stress
python -m pipeline.bench scaling --reps 3 --engines polars_lazy --limit-mb 4000
python -m pipeline.bench stress --engines polars_lazy --limit-mb 4000
python -m pipeline.bench memory --months 2023-01..2024-12 --engine duckdb   # needs the 2023 files from fetch
python -m pipeline.charts --bench results/bench/<ts> --stress results/bench/stress-<ts> --lazy-bench results/bench/<ts> --lazy-stress results/bench/stress-<ts>
python -m pipeline.costmodel --bench results/bench/<ts> --stress results/bench/stress-<ts> --lazy-bench results/bench/<ts> --lazy-stress results/bench/stress-<ts>
```

- **Runtime:** 52 s for the 12 month pipeline with DuckDB, 19 s with eager Polars, on this PC when it was idle. The full scaling benchmark takes about 10 minutes.
- **Disk:** about 0.7 GB raw plus 1.4 GB for the lake.
- **Models:** none. No LLM is used.
- **API cost:** none. The only paid-service lookups were the public price pages.
- **Files:** `pipeline/` (code), `tests/`, `eval/PROTOCOL.md`, `results/` (benchmarks, DQ reports, cost model, drift demo, never overwritten), `docs/` (images, `DECISIONS.md`, `RUNBOOK.md`).
