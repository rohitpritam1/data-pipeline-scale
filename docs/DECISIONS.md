# Decisions

Numbers in this file come from `results/` (measured on this PC) or `results/cost_model.md` (estimates). Where a threshold is my
judgement and not a measurement, it says so.

- **Why DuckDB here.** The data is 41.2M rows and 693 MB of Parquet, one month at a time is 3 to 4M rows. A 12 month run takes
  52 s and peaks at 2.2 GB on one machine, so a cluster would add cost and moving parts and no speed that matters.
  DuckDB is the primary engine because it does the whole job in SQL (the rules, the window dedup, the percentiles read like
  the spec), it spills to disk instead of dying (the unpartitioned test finished in 48 s at 3.7 GB while writing about 30 GB in total, mostly
  spill), and its gold stage reads only the needed columns (gold peak 0.23 GB against 1.66 GB for Polars). Polars is faster
  here and I would pick it for a pure speed job. The lazy Polars version took 31 s against 106 s for DuckDB in a paired run of 12 months
  on the same busy PC, and used less memory by month (1.53 GB against 2.13 GB). It is kept as the comparison because the
  honest answer to "which engine" is "it depends on what you need", and because running engines against one set of tests
  catches rule bugs that a single implementation hides. The deciding difference is memory behaviour. DuckDB can go past RAM by
  spilling. Lazy Polars needs about 76 bytes of RAM per row at most for the one-partition silver stage (3.1 GB for 41M rows) and has no spill.
  The first Polars version, which loaded each partition fully before filtering, was stopped at 6 GB. That was my implementation. A streaming
  rewrite needed more than the obvious change (separate sinks, a hash-first duplicate check, streaming for that check) and is described in the README.

- **When I would move to Spark or Databricks, and the numbers that trigger it.** These are my thresholds, derived from the
  measured throughput of about 800,000 rows per second on 4 threads. They were not measured on Spark.
  1. One partition above about 200M rows (about 5x this entire year in one partition). This number is a judgement. By straight-line
     extrapolation of the 41M row runs (not measured at that size), lazy Polars would need about 15 GB at 200M rows (76 bytes per row at
     most) and DuckDB would move about 110 GB read and 150 GB written through temp files at its 3 GB limit. Half of a 64 GB VM is 32 GB, so
     lazy Polars would still fit, and the disk traffic is what makes DuckDB slow there. First answer is finer partitions (daily). If a single day is still that big, go distributed.
  2. A full rebuild that does not fit its window. At 0.8M rows per second one hour holds about 2.9 billion rows on this PC
     (about 70x this year). A 16 vCPU VM could hold up to 4x that only if the job scaled perfectly, which was not measured. Below that, buy a bigger VM first.
  3. Needs the pipeline does not have: several writers on the same table, MERGE or time travel, row level access control, or
     many teams sharing the lake. These point to a table format and a platform (Delta or Iceberg on Databricks), whatever the data size.
  4. Cost is not a trigger. In the estimates, the single VM is the cheapest option at 1x and at 10x. Serverless depends on how long
     the warehouse idles: with 600 s idle it is $0.47 per monthly run, still under $1.30 for a 412M row year in every option. The cost of
     a platform is the people and the operations, not the compute. At an assumed $50 per engineer hour (an assumption), one hour pays for
     9 years of monthly runs on the most expensive option.

- **Partitioning choice: `month=YYYY-MM`.** It matches how the source delivers data (one file per month), so a late, corrected
  or drifted file maps to exactly one partition and "re-run a month" is the unit of repair. It also keeps memory bounded: peak
  memory was 1.6 to 2.2 GB (DuckDB) from 1 to 12 months, and 1.6 to 2.3 GB over 24 months in one process. It follows the size of
  the largest month, with a small drift of about 11 MB per month that I did not investigate. Daily partitions were
  rejected for now: a silver day would be about 110,000 rows and 2 MB, which is the small files problem, and gold is only 3 MB for the
  whole year. At 10x, a month is still only about 500 to 600 MB of Parquet and fine. At 100x I would partition by day.

- **Quarantine, not drop.** Every row that fails a rule is written to `quarantine/` with its full original values, a primary
  reason and every reason that applies. 1,451,913 of 41,169,720 rows (3.53%) were quarantined in 2024, and 99.7% of them come from
  two rules, negative amounts and zero distance with a fare. Those two look like refunds, disputes and cancelled trips, which
  are business events and not garbage, so finance or product may want them back. Dropping would have hidden a 3.5% slice of
  revenue activity with no way to reverse the call. The pipeline also checks that rows in equal silver plus quarantine every
  month and refuses to publish if not. The cost is storage (26 MB for the year).

- **Money in integer cents, results identical across runs.** Silver stores amounts as integer cents, so sums do not depend on
  the order threads add things. This is what makes the byte-identical idempotency test possible with a multi-threaded engine,
  and it let the two engines agree exactly on silver and quarantine.

- **Publishing is per partition, not transactional.** A partition is built in a temp folder and swapped in, so a partition is
  either old or new (two renames leave a short gap if the process dies between them). Bronze, silver and gold are published one after another, so a crash between silver and gold leaves gold one
  step behind until the month is re-run. A table format (Delta or Iceberg) would close this gap. I did not add one because it is
  a heavy dependency for this size, and the runbook documents the recovery (re-run the month).

- **Deliberately not done.** No orchestrator (cron or Airflow would call the CLI, the exit codes are the contract). No cloud
  run, so every cloud number is an estimate, and the serverless idle time is shown as a range because I did not verify a default. No cold cache or network storage timing, every run read from a local SSD with a warm
  OS cache after the first run. No incremental logic inside a month. No dashboard. Rules were written from the data's documented
  fields and from looking at the 2024 files, with no separate holdout year, so the 3.53% should not be read as an accuracy.

- **What changes at 100x.** Daily partitions and a table format. Hive-style paths on object storage, with the swap done by a
  manifest or table commit because renaming a folder is not atomic there. A scheduler with retries and the freshness and volume
  alerts from the runbook. The quarantine reasons moved into a table so they can be trended. Probably a distributed engine for the
  silver dedup if one day still exceeds a single node, otherwise a larger VM and the same code.
