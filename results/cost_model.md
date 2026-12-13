# Cost model and 10x projection (ESTIMATES, not measurements)

Prices were looked up on 2026-12-13. They are public list prices, on-demand, US East. No discounts, savings plans, spot or commit. Every cloud figure below is an estimate built from the measured runtimes on this PC and the assumptions listed. None was measured on a cloud.

## Measured inputs (this PC, 4 threads, median of 3)

| engine | rows (12 months) | seconds, 12 months | seconds, 1 month | fit: seconds = a + b x million rows | R squared | peak memory, by month |
|---|---:|---:|---:|---|---:|---:|
| duckdb | 41,169,720 | 51.7 | 3.2 | -0.74 + 1.273 x M | 0.9999 | 2.18 GB |
| polars | 41,169,720 | 19.4 | 1.2 | -0.37 + 0.483 x M | 0.9979 | 2.37 GB |

## Assumptions

- Single VM: runtime on the VM = measured DuckDB runtime x 1.0 / 1.5 / 2.5 (low / mid / high). Reason: a cloud vCPU is one hyperthread; this PC runs 4 threads on fast desktop cores. Plus 120 s startup (boot, install dependencies, pull code (billed)).
- Serverless SQL warehouse: runtime = measured DuckDB runtime x 0.5 / 1.0 / 2.0. Reason: 2X-Small is a small cluster; SQL engine similar to a laptop engine. Unknown, so a wide range. Plus 60 s idle tail (assumed auto-stop tail after the last query).
- Spark cluster: 1 primary + 2 core, m8g.xlarge each, 12 vCPU in total. Runtime = measured DuckDB runtime x 0.7 / 1.5 / 3.0. Reason: 12 vCPU against our 4 threads, but Spark pays shuffle and JVM overhead at this size. Plus 600 s startup (cluster provisioning and bootstrap, billed, assumed 10 minutes for a transient cluster).
- Billing minimum of 60 seconds is applied to every scenario. Data transfer, S3 requests, EBS, orchestration and engineer time are not included.
- The multipliers are guesses with a stated reason, not benchmarks. Treat the low to high range as the answer, not the mid value.

## Prices used

- EC2 m8g.xlarge on-demand 0.17952 USD/h. https://aws.amazon.com/emr/pricing/ (table 'Amazon EMR on Amazon EC2', column 'Amazon EC2 On-Demand hourly rate', row m8g.xlarge, US East (N. Virginia))
- EMR uplift m8g.xlarge 0.04488 USD/h. https://aws.amazon.com/emr/pricing/ (same table, column 'Amazon EMR hourly rate', row m8g.xlarge). EMR is billed per second with a one-minute minimum (same page).
- Databricks SQL Serverless 0.7 USD/DBU, 2X-Small = 4 DBU/h. https://www.databricks.com/product/pricing/databricks-sql (redirects to /product/pricing/databricks-lakehouse), read 2026-12-13; DBU/h from https://learn.microsoft.com/en-us/azure/databricks/resources/pricing ('Serverless DBU consumption by SKU', SQL Serverless). This is the Azure Databricks docs page. The equivalent AWS page could not be read, so the same sizes are assumed to apply.
- BigQuery on-demand 6.25 USD/TiB. https://cloud.google.com/bigquery/pricing (Queries on-demand row)
- S3 Standard 0.023 USD/GB-month. AWS public price list feed used by https://aws.amazon.com/s3/pricing/ (saved as results/pricing/s3.json), US East (N. Virginia)


## ESTIMATE: one monthly run (about 3.4M rows)

| scenario | low | mid | high | billed seconds (mid) |
|---|---:|---:|---:|---:|
| a) single VM, DuckDB | $0.0062 | $0.0063 | $0.0065 | 126 |
| b) serverless SQL warehouse | $0.0483 | $0.0500 | $0.0534 | 64 |
| c) Spark cluster (EMR) | $0.1128 | $0.1134 | $0.1146 | 606 |

## ESTIMATE: full-year backfill today (41.2M rows)

| scenario | low | mid | high | billed seconds (mid) |
|---|---:|---:|---:|---:|
| a) single VM, DuckDB (m8g.xlarge, 4 vCPU 16 GiB) | $0.0086 | $0.0098 | $0.0124 | 197 |
| b) serverless SQL warehouse (Databricks 2X-Small, 4 DBU/h) | $0.0668 | $0.0868 | $0.1270 | 112 |
| c) Spark cluster (EMR on EC2, 3 x m8g.xlarge) | $0.1190 | $0.1267 | $0.1412 | 677 |

## ESTIMATE: full-year backfill at 10x data (412M rows)

| scenario | low | mid | high | billed seconds (mid) |
|---|---:|---:|---:|---:|
| a) single VM, DuckDB (m8g.xlarge, 4 vCPU 16 GiB) | $0.0321 | $0.0451 | $0.0712 | 905 |
| b) serverless SQL warehouse (Databricks 2X-Small, 4 DBU/h) | $0.2502 | $0.4537 | $0.8607 | 583 |
| c) Spark cluster (EMR on EC2, 3 x m8g.xlarge) | $0.1807 | $0.2590 | $0.4058 | 1,385 |

Pay-per-byte cross-check (BigQuery on-demand, ESTIMATE): about 11.3 GiB processed for a year run, $0.0688 before the 1 TiB monthly free tier, $0.6880 at 10x. Bytes come from standard column widths (sum of standard BigQuery column widths for the 17 business columns (2 timestamps 8 B, 6 ints 8 B, 10 floats 8 B, 1 short string about 3 B)), not from a BigQuery run.
Storage (S3 Standard, ESTIMATE): the lake is 1.41 GB, about $0.0324 per month, $0.3237 at 10x.

## 10x projection

Method: runtime is projected from a straight-line fit of the four measured points (1, 3, 6, 12 months). Memory is projected two ways, because 'ten times bigger' can mean two things.

- duckdb: 10x rows = 412M. Runtime on this PC from the fit: 8.7 minutes (simple 10 x measured: 8.6 minutes).
- polars: 10x rows = 412M. Runtime on this PC from the fit: 3.3 minutes (simple 10 x measured: 3.2 minutes).

- Ten times more months (more history, same partition size): memory stays at the by-month peak above. This is measured by the 1, 3, 6, 12 month runs.
- Each partition ten times bigger: the stress test processes all 12 months as one partition (about 11x the largest month). DuckDB: 47.949 s, peak 3.69 GB. Polars: aborted by the 6 GB guard after 2.1 s.

Throughput on this PC (DuckDB, full pipeline): 796,921 rows per second. A 1 hour window holds about 2,869M rows, a 4 hour window 11,476M rows on this machine (4 threads). A 16 vCPU VM would hold up to 4x that only if the job scaled perfectly, which is an upper bound and was not measured.

