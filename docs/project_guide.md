# AEFS DuckDB Project — Complete Guide & Walkthrough

This guide explains the entire project from scratch: the business problem, the raw CSV datasets, the data quality issues discovered, the DuckDB warehouse design, the Python ETL code, and how the tests verify everything.

---

## 1. What This Project Does

The repository processes **AEFS (Apartment/Estate Facility Services) service request tickets** across **14 residential/commercial sites** over **12 months** (`2025_11` to `2026_10`).

Each month comes as a separate CSV file in `AEFS_requests_Nov25_Oct26/`, along with one SLA targets file (`AEFS_requests_targets.csv`). Because the raw CSV files contain messy real-world data (mixed date formats, missing fields, duplicate ticket IDs, test entries, and inconsistent site/priority/category names), we cannot query them reliably as-is.

This project builds a clean, repeatable **DuckDB data warehouse pipeline** that:
1. Reads each monthly CSV file safely and preserves every original row in a raw staging table.
2. Checks every single row for data-quality problems and sends bad rows to a rejects table with a clear **reason code**.
3. Cleans and standardizes valid rows (dates, site names, categories, priorities, flat numbers) and computes **SLA breach status** and **penalty amounts** using `AEFS_requests_targets.csv`.
4. Builds daily site-level KPI summaries (`daily_site_metrics`).
5. Guarantees **idempotency** — loading the same month twice produces the exact same row counts instead of duplicating data.

---

## 2. Repository Structure

| File / Folder | Purpose |
|---|---|
| `AEFS_requests_Nov25_Oct26/` | Input data: 12 monthly CSVs (`AEFS_requests_2025_11.csv` … `AEFS_requests_2026_10.csv`, 31,722 total rows) + `AEFS_requests_targets.csv` (14 sites). |
| [docs/design.md](design.md) | Formal DuckDB warehouse design document: lists all 6 tables, every column, normalization rules, and all 14 row-check reason codes. |
| [docs/project_guide.md](project_guide.md) | This plain-English walkthrough explaining how every part of the project works. |
| `src/aefs/__init__.py` | Package entry point exporting public functions (`init_db`, `load_month`, `load_all_months`, `load_dim_site`, `get_table_counts`, `ReasonCode`). |
| `src/aefs/schema.py` | SQL `CREATE TABLE IF NOT EXISTS` statements for all 6 DuckDB tables (`ensure_schema`). |
| `src/aefs/checks.py` | Row-level validation rules, all 14 `ReasonCode` definitions, timestamp/flat/category/site/priority normalization, and SLA calculation. |
| `src/aefs/loader.py` | Main ETL engine (`load_month`, `load_all_months`) using DuckDB transactions, PyArrow fast bulk inserts, and CLI execution. |
| `tests/test_repeat_load.py` | Verifies that loading the same month (`2025_11`) twice leaves data table row counts unchanged. |
| `tests/test_design_and_checks.py` | Verifies `docs/design.md` covers all tables and reason codes, tests every `ReasonCode`, and tests loading all 12 months (`31,722` rows). |
| `pyproject.toml` | Configures `pytest` (`pythonpath = ["src"]`, `testpaths = ["tests"]`) so tests run with a single command. |
| `requirements.txt` | Python dependencies (`duckdb==2.0.1`, `pyarrow==26.0.1`, `pytest==9.2.0`, etc.). |
| `.gitignore` | Prevents committing `.venv/`, `__pycache__/`, `.pytest_cache/`, and local `*.duckdb` database files to GitHub. |

---

## 3. What Data Problems Were Found in the Raw CSVs

Before writing the pipeline, we profiled all 12 monthly CSV files (`31,722` total rows) and found several real-world data issues that the ETL handles:

1. **Multiple timestamp formats** in `RAISED_ON` and `COMPLETED_ON`:
   - `DD-MM-YYYY HH:MM` (e.g., `08-11-2025 20:24`)
   - `DD/MM/YY hh:mm AM/PM` (e.g., `14/11/25 06:22 AM`)
   - ISO-8601 `YYYY-MM-DDTHH:MM:SS` (e.g., `2025-11-19T13:29:00`)
2. **Site aliases & missing sites**:
   - `1,294` rows have an empty `SITE`.
   - Aliases exist instead of official site names: `GROVE` (actually `THE GROVE`), `PALM COURT S-65` (`PALM COURT`), and `Aravali Hts S-57` (`ARAVALI HEIGHTS`).
3. **Priority aliases & missing priorities**:
   - `1,910` rows have an empty `PRIORITY`.
   - Non-standard labels appear: `Urgent` (maps to `P1`) and `High` (maps to `P2`).
4. **Mixed-case status values**:
   - `COMPLETED` vs `completed`, `OPEN` vs `open`, `ON HOLD` vs `on hold`, `ASSIGNED` vs `assigned`.
5. **Synthetic test records**:
   - `129` rows have `CATEGORY = 'TEST'` and `RESIDENT = 'TEST TEST'`.
6. **Duplicate `REQ_NO` values**:
   - `1,088` `REQ_NO` values appear more than once (some exact copies, some differing by `SOURCE`, and some where a `TEST` row reused an existing `REQ_NO`).
7. **Completed before raised**:
   - `296` rows have `COMPLETED_ON` earlier than `RAISED_ON` (negative resolution duration).
8. **Variant categories and flat formats**:
   - Categories like `Tap leak`, `PLUMBING - LEAKAGE`, `MCB tripping`, `ELECTRICAL - NO POWER IN FLAT`, `Lift stuck`, and `LIFT NOT WORKING`.
   - Flat formats like `T8-804`, `9-402`, `Tower 8 / 1404`, and `COMMON`.
9. **Cross-month raised dates**:
   - A small number of rows in a month file (for example, in `2026_06`) have `RAISED_ON` on the last day of the prior month (`2026-05-31`).

---

## 4. How the 6 DuckDB Tables Work Together

The warehouse follows a classic **Bronze -> Quarantine/Audit -> Silver/Gold** layered architecture inside DuckDB (defined in `src/aefs/schema.py` and documented in [docs/design.md](design.md)):

```
CSV Files (Monthly CSV + Targets CSV)
   │
   ├──► dim_site            (Dimension: 14 sites with SLA hours, rates, monthly caps)
   ├──► raw_requests        (Raw: exact strings from CSV + lineage metadata)
   │
   ▼  [Row-Level Quality Checks in checks.py]
   ├──► reject_requests     (Rejects: rows failing checks + reason_code + reason_detail)
   └──► fact_requests       (Fact: clean, normalized tickets + SLA breach & penalty)
           │
           ▼  [SQL Daily Aggregation]
        daily_site_metrics  (Daily: KPI summary per date and site)

etl_run_log                 (Run Log: tracks every load run, file SHA-256 hash, status, counts)
```

### Summary of Each Table
1. **`raw_requests` (Raw table)**: Keeps every row from the CSV untouched as strings, plus `run_id`, `load_month`, `source_file`, `row_num`, and `ingested_at`. Nothing is dropped here so you always have full traceability back to the CSV.
2. **`reject_requests` (Rejects table)**: Stores every row that failed validation, with `reason_code` (machine-readable code) and `reason_detail` (human-readable explanation) so operations can fix source data.
3. **`etl_run_log` (Run log table)**: Records one row per execution of `load_month`, including the CSV's SHA-256 `file_hash`, `rows_read`, `rows_loaded`, `rows_rejected`, timestamps, and `status` (`SUCCESS`, `NO_CHANGE`, or `FAILED`).
4. **`dim_site` (Dimension table)**: Loaded from `AEFS_requests_targets.csv`. Stores the 14 canonical sites (`site_key`, `site_name`), SLA target hours (`p1_hrs`, `p2_hrs`, `p3_hrs`), `hours_basis` (`CLOCK` or `WORKING`), penalty rates (`p1_rate`, `p2_rate`, `p3_rate`), and `monthly_cap_rs`.
5. **`fact_requests` (Fact table)**: The clean, analysis-ready ticket table (`req_no` primary key). Every row has parsed timestamps, canonical site/priority/category/status, extracted `tower` and `unit_no` (or `is_common_area`), `sla_target_hrs`, `resolution_hrs`, `sla_breached`, and `penalty_rs`.
6. **`daily_site_metrics` (Daily table)**: Aggregates `fact_requests` by `(metric_date, site_key)` into daily counts (`total_requests`, `completed_requests`, `open_requests`, `p1_count`, `p2_count`, `p3_count`, `sla_breached_count`), `sla_compliance_pct`, `avg_resolution_hrs`, and `estimated_penalty_rs`.

---

## 5. Step-by-Step: How `src/aefs/` Processes a Month

When `load_month(conn, csv_path)` runs in `src/aefs/loader.py`:

### Step 1: Prepare Run & Check Previous Hash
- Infers `load_month` (e.g. `"2025_11"`) from the filename.
- Computes the SHA-256 `file_hash` of the CSV file.
- Checks `etl_run_log` to see if the exact same `file_hash` was already loaded for that `load_month` (used to mark the run status as `NO_CHANGE` on repeat runs vs `SUCCESS` on new/changed runs).

### Step 2: Transactional Partition Replacement (Idempotency)
Inside `BEGIN TRANSACTION ... COMMIT`:
1. **Upsert `dim_site`** from `AEFS_requests_targets.csv` using `ON CONFLICT (site_key) DO UPDATE`.
2. **Capture `prior_dates`**: Records which `metric_date` dates were previously in `fact_requests` for this `load_month` (so daily aggregates stay accurate even if dates shift).
3. **Delete existing partition rows** for `load_month` from `fact_requests`, `reject_requests`, and `raw_requests`.
4. **Load existing `req_no` keys** remaining in `fact_requests` (from other months) into `seen_req_nos` to prevent cross-month duplicate primary keys.

### Step 3: Row-by-Row Validation & Transformation (`checks.py`)
For each CSV row, `validate_and_transform_row` runs checks in a deliberate order:
1. **`MISSING_REQ_NO`** — rejects blank `REQ_NO`.
2. **`TEST_RECORD`** — rejects `CATEGORY == 'TEST'` or `RESIDENT == 'TEST TEST'` *before* duplicate checking, so a test copy sharing a real `REQ_NO` does not cause the real ticket to be rejected.
3. **`DUPLICATE_REQ_NO`** — rejects if `req_no` is already in `seen_req_nos`.
4. **`MISSING_SITE` / `UNKNOWN_SITE`** — normalizes site aliases (`GROVE` -> `THE GROVE`, `PALM COURT S-65` -> `PALM COURT`, `ARAVALI HTS S-57` -> `ARAVALI HEIGHTS`) and checks against `dim_site`.
5. **Timestamp & Status Checks**:
   - `INVALID_RAISED_ON` / `INVALID_COMPLETED_ON` — parses all 3 date/time formats.
   - `INVALID_STATUS` — uppercases and validates against `COMPLETED`, `OPEN`, `ON HOLD`, `ASSIGNED`.
   - `MISSING_COMPLETED_ON` — rejects `COMPLETED` tickets without a completion time.
   - `COMPLETED_ON_NON_CLOSED` — rejects non-`COMPLETED` tickets that unexpectedly have a completion time.
   - `COMPLETED_BEFORE_RAISED` — rejects rows where `COMPLETED_ON < RAISED_ON`.
6. **`MISSING_PRIORITY` / `UNKNOWN_PRIORITY`** — maps `Urgent` -> `P1`, `High` -> `P2`, or keeps `P1`/`P2`/`P3`.
7. **`INVALID_MOBILE`** — checks for a valid 10-digit numeric mobile number.

If all checks pass, `validate_and_transform_row` normalizes `category_norm`, splits `FLAT` into `tower`, `unit_no`, and `is_common_area`, and calculates:
- `resolution_hrs = (completed_on - raised_on) / 3600` (for `COMPLETED` tickets)
- `sla_breached = resolution_hrs > sla_target_hrs`
- `penalty_rs = penalty_rate` if `sla_breached` else `0.0`

### Step 4: Fast Bulk Insert & Daily Refresh
- Uses PyArrow (`_bulk_insert` with explicit schemas `_RAW_ARROW_SCHEMA`, `_FACT_ARROW_SCHEMA`, `_REJECT_ARROW_SCHEMA`) registered as temporary DuckDB views to insert thousands of rows in milliseconds.
- Calls `_refresh_daily_site_metrics` for all `affected_dates = sorted(prior_dates | new_dates)`. Recomputing by `metric_date` from `fact_requests` avoids primary-key collisions when a CSV contains a few rows from the previous month's boundary date (like `2026-05-31` inside `2026_06`).
- Inserts an audit record into `etl_run_log` and commits the transaction.

---

## 6. How the Tests Prove It Works

### `tests/test_repeat_load.py` (Task 2)
- Loads `AEFS_requests_2025_11.csv` into a fresh temporary DuckDB database.
- Records and prints row counts across all 5 data tables (`raw_requests`, `reject_requests`, `dim_site`, `fact_requests`, `daily_site_metrics`):
  - `2,321` raw rows -> `2,019` clean rows in `fact_requests` + `302` quarantined rows in `reject_requests`, `14` sites in `dim_site`, and `416` rows in `daily_site_metrics`.
- Loads `AEFS_requests_2025_11.csv` a **second time**, records and prints the counts again, and asserts they are **identical**.
- Verifies `etl_run_log` recorded `["SUCCESS", "NO_CHANGE"]`.

### `tests/test_design_and_checks.py`
- **`test_design_doc_covers_all_tables_and_reason_codes`**: Ensures [docs/design.md](design.md) stays in sync with all 6 tables and all 14 `ReasonCode` values in code.
- **`test_reason_codes_reject_invalid_rows`**: Unit-tests every single one of the 14 `ReasonCode` cases individually.
- **`test_full_twelve_month_load_conservation`**: Loads all 12 monthly CSVs (`31,722` rows total) and verifies `raw_requests == fact_requests + reject_requests` with zero errors.

---

## 7. Useful Commands

Run all tests (one command):
```powershell
.\.venv\Scripts\pytest.exe -s
```

Run only the repeat-load test:
```powershell
.\.venv\Scripts\pytest.exe tests/test_repeat_load.py -s
```

Load all 12 months into a local DuckDB file (`aefs_warehouse.duckdb`):
```powershell
.\.venv\Scripts\python.exe -m aefs.loader --db aefs_warehouse.duckdb --data-dir AEFS_requests_Nov25_Oct26
```
