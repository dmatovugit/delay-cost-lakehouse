# OpsDB Incremental Ingestion — Acceptance Report

## 1. Objective

Validate the first incremental ingestion cycle from SQL Server OpsDB into the Databricks Unity Catalog landing volume using SQL Server Change Tracking, Python, Parquet, and PySpark.

## 2. Source Configuration

- Source database: OpsDB
- Database platform: SQL Server 2025 Developer
- Deployment: Docker container sql2025
- Carrier: OO — SkyWest Airlines
- Baseline period: January–April 2026
- Incremental period: May 2026
- Baseline Change Tracking version: 0
- Incremental Change Tracking version: 1

## 3. Reconciliation Results

| Table | Baseline | Incremental | Combined |
|---|---:|---:|---:|
| Aircraft | 529 | 10 | 539 |
| Airports | 253 | 7 | 260 |
| Flights | 274747 | 75994 | 350741 |
| Total | 275529 | 76011 | 351540 |

## 4. Change Tracking Results

- Insert operations: 76011
- Update operations: 0
- Delete operations: 0
- Last synchronization version: 1
- Pending batch: null

## 5. Validation Results

- SQL Server source reconciliation: PASS
- Local Parquet row count validation: PASS
- Unity Catalog file presence verification: PASS
- Local and remote file size reconciliation: PASS
- Databricks schema compatibility: PASS
- Databricks row count reconciliation: PASS
- Change Tracking metadata validation: PASS
- Primary-key uniqueness validation: PASS
- Monthly flight reconciliation: PASS
- Automated Python regression tests: 26 of 26 passed

## 6. Monthly Flight Distribution

| Month | Flights |
|---|---:|
| January 2026 | 66168 |
| February 2026 | 62073 |
| March 2026 | 73391 |
| April 2026 | 73115 |
| May 2026 | 75994 |
| Total | 350741 |

## 7. Acceptance Status

The first insert-only incremental ingestion cycle has successfully completed reconciliation from SQL Server through Databricks PySpark.

## 8. Outstanding Validation

- No-change extraction idempotency
- Duplicate monthly load protection
- June incremental ingestion
- UPDATE propagation
- DELETE propagation
- Bronze Delta ingestion
- Silver Delta MERGE and replay validation

## 9. Conclusion

The extraction framework successfully captured and delivered 76011 incremental records while advancing the synchronization watermark from version 0 to version 1.

The combined baseline and incremental datasets reconcile to 351540 source records with no duplicate or null primary keys.

Full incremental ingestion acceptance remains subject to the outstanding validation scenarios.

## Final May Incremental Acceptance Results

**Acceptance date:** December 1, 2026

**Source system:** SQL Server 2025 — OpsDB

**Source carrier:** SkyWest Airlines (OO)

**Incremental synchronization window:** Change Tracking version 0 to version 1

### Data Reconciliation

| Table | Baseline | Incremental | Total |
|---|---:|---:|---:|
| Aircraft | 529 | 10 | 539 |
| Airports | 253 | 7 | 260 |
| Flights | 274,747 | 75,994 | 350,741 |
| Total | 275,529 | 76,011 | 351,540 |

### Acceptance Results

- SQL Server incremental loading: PASS
- Change Tracking reconciliation: PASS
- Local Parquet validation: PASS
- Unity Catalog file upload: PASS
- Databricks schema and row count reconciliation: PASS
- Primary key uniqueness validation: PASS
- Monthly flight reconciliation: PASS
- Local no-change extraction idempotency: PASS
- Local SHA256 checksum preservation: PASS
- Remote SHA256 checksum verification: PASS
- Python regression testing: 26 of 26 tests passed

### Final Synchronization State

- Baseline completed: True
- Last synchronization version: 1
- Current SQL Server Change Tracking version: 1
- Pending batch: None
- Incremental Parquet files: 3
- Remote checksum mismatches: 0

### Lessons Learned

The initial PowerShell remote integrity validation produced a false negative because Databricks CLI console output was captured alongside structured validation objects. Filtering the structured records corrected the validation result. Future validation scripts should suppress successful CLI output when collecting structured results.

### Acceptance Decision

The May incremental insert ingestion cycle has successfully passed all technical acceptance criteria.

Live update and delete scenarios, persistent Bronze Delta ingestion, and Silver Delta MERGE processing remain future implementation milestones.