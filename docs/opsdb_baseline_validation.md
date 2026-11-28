# OpsDB Baseline Migration Validation

## Validation Date

November 28, 2026

## Objective

Validate the initial migration of the legacy Peachtree Air OpsDB SQL Server database into the Databricks Unity Catalog landing layer.

## Source Environment

- SQL Server 2025 Developer Edition
- Docker container: sql2025
- Database: OpsDB
- Carrier: OO — SkyWest Airlines
- Source period: January–April 2026
- Extraction isolation level: SNAPSHOT
- Initial Change Tracking watermark: 0

## Target Environment

- Databricks Free Edition
- Serverless compute
- Catalog: peachtree_dev
- Schema: landing
- Volume: opsdb
- File format: Apache Parquet

## Reconciliation Results

| Source Table | Expected Rows | Actual Rows | Difference | Status |
|---|---:|---:|---:|---|
| dbo.Aircraft | 529 | 529 | 0 | PASS |
| dbo.Airports | 253 | 253 | 0 | PASS |
| dbo.Flights | 274,747 | 274,747 | 0 | PASS |
| Total | 275,529 | 275,529 | 0 | PASS |

## Validation Method

1. Extract the SQL Server baseline under snapshot isolation.
2. Serialize source records into Parquet files.
3. Upload files using the Databricks CLI.
4. Read the uploaded files using PySpark on Databricks serverless compute.
5. Compare source and destination row counts.

## Result

PASS — All three source tables reconcile exactly against the Databricks landing files by row count.

Notebook execution time: approximately 23.7 seconds.

## Limitations

Row-count reconciliation does not independently establish column-level data equality. Incremental synchronization, update propagation, delete propagation and replay recovery require additional validation.

## Next Milestone

Implement incremental extraction using SQL Server Change Tracking, version-based Parquet filenames, persistent synchronization state and retry-safe uploads.