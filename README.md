# Visit CSV ingestion — Python 3 + MySQL 8

## Scope
A local, restartable ingestion pipeline for `inbox/visits_*.csv`. The
100,000-row performance file is run separately using `--input-dir performance`
and a clean test schema. No cloud, Spark, Snowflake or orchestrator is used.

## Requirements
- Python 3.10+
- MySQL 8.0+
- Python packages in `requirements.txt`

## Setup (Windows PowerShell)
```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Create schema and configuration
mysql -u root -p < schema.sql

$env:MYSQL_HOST="127.0.0.1"
$env:MYSQL_PORT="3306"
$env:MYSQL_USER="root"
$env:MYSQL_PASSWORD="your_password"
$env:MYSQL_DATABASE="visit_ingestion"

python pipeline.py
```

Put the four supplied files under `inbox/` without modifying them. The
pipeline sorts matching filenames lexicographically before processing.

## Run commands
```powershell
python pipeline.py
python pipeline.py --batch-size 1000
python pipeline.py --file visits_20260301.csv
```

Second run: run `python pipeline.py` again. Successful unchanged files are
reported as SKIP; no facts, rejects, history or successful watermark rows are
modified.

### Performance run — isolated database
Create a separate database, apply schema.sql to it, set `MYSQL_DATABASE` to
that database, then:
```powershell
python pipeline.py --input-dir performance --batch-size 1000
```
Do not run the performance file against the core submission database.

## Counter definitions and reconciliation
- `rows_read`: every data record returned by the CSV reader; header excluded.
- `valid_rows`: rows passing field-level validation, before duplicate handling.
- `accepted_candidates`: one latest, unambiguous candidate per key after
  within-file resolution; target-table equal-timestamp conflicts are still
  counted as candidates but are rejected at comparison time.
- `inserted`: candidate created a new fact row.
- `updated`: candidate had a newer timestamp and replaced the fact row.
- `stale`: candidate timestamp was older than the stored fact.
- `unchanged`: candidate matched the stored row at the same timestamp.
- `duplicates_superseded`: valid rows discarded because they were older
  versions or repeated copies of the same latest record.
- `rejects`: invalid rows + all latest rows in an intra-file latest-timestamp
  conflict + candidates conflicting with an existing fact at equal timestamp.
- `rows_loaded`: inserted + updated.

Counters reconcile as:
1. `rows_read = invalid_field_rows + valid_rows`.
2. `valid_rows = duplicates_superseded + intra_file_conflict_rows
   + accepted_candidates`.
3. `accepted_candidates = inserted + updated + stale + unchanged
   + target_equal_timestamp_conflicts`.
4. `rejects = invalid_field_rows + intra_file_conflict_rows
   + target_equal_timestamp_conflicts`.

The two conflict sub-counts are represented in `visit_reject.reject_reason`;
the aggregate counter is `rejects`.

## Tests
Unit tests:
```powershell
pytest -q
```
MySQL integration tests must use a disposable database. Apply schema.sql to
that database, set `MYSQL_DATABASE` accordingly, then:
```powershell
$env:RUN_MYSQL_TESTS="1"
pytest -q
```
The integration harness covers within-file duplicate resolution, invalid data,
equal timestamp conflicts, header-only files, changed-file integrity checks,
rollback and retry. The failure test injects an exception after fact work has
begun and verifies no fact or watermark commits.

## Failure and retry
A file's fact changes, rejects, history rows and successful watermark are
committed in one InnoDB transaction. Any exception triggers `ROLLBACK`.
Because no successful watermark remains, the same unchanged file is eligible
for retry. A changed file with a committed successful watermark is rejected
as an integrity error.

## Reconciliation
Open `reconcile.sql`, set `@selected_visit_date`, and execute it in MySQL.
The independent expected state is the latest accepted row per `visit_id` in
`visit_history`, not a sum of all historical versions. This supports updates
that move a visit to another date or change its amount.
