# Schema drift and late-file simulation

Real 2024 files, first 200,000 rows each, altered as described. Run with:

```
python scripts/drift_demo.py
```

Process exit code: **2** (non-zero means at least one month failed, so an orchestrator would alert).

## What the pipeline logged

| month | event | detail |
|---|---|---|
| 2024-05 | schema_check (fail) | missing required column tip_amount; unknown extra columns ignored: ['tip'] |
| 2024-05 | month_rejected (schema_drift) | yellow_tripdata_2024-05.parquet: missing required column tip_amount |
| 2024-06 | schema_check (fail) | column trip_distance changed type family: expected number, got string |
| 2024-06 | month_rejected (schema_drift) | yellow_tripdata_2024-06.parquet: column trip_distance changed type family: expected number, got string |
| 2024-07 | schema_check (warn) | column Airport_fee arrived as airport_fee; unknown extra columns ignored: ['cbd_congestion_fee'] |
| 2024-08 | month_skipped (missing_input) | yellow_tripdata_2024-08.parquet has not arrived yet (see docs/RUNBOOK.md, late files) |
| 2024-09 | schema_check (ok) | clean |

## What reached the lake

| month | bronze | silver | gold | DQ report status |
|---|---|---|---|---|
| 2024-05 | no | no | no | rejected_schema_drift |
| 2024-06 | no | no | no | rejected_schema_drift |
| 2024-07 | yes | yes | yes | ok |
| 2024-08 | no | no | no | no report (file never arrived) |
| 2024-09 | yes | yes | yes | ok |

The two drifted months are rejected before any data is read, the late month is reported as missing,
and the other months still complete. The rejected months leave no partial output behind.
