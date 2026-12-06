# AEFS Service Requests — DuckDB Design Document

## Overview

This document defines the DuckDB analytical warehouse schema, data-cleaning rules, row-level quality checks (reason codes), and idempotent monthly loading strategy for the **AEFS Facility Service Requests** dataset (`AEFS_requests_Nov25_Oct26`).

Each monthly CSV (`AEFS_requests_YYYY_MM.csv`) is ingested into DuckDB, validated against SLA target metadata (`AEFS_requests_targets.csv`), routed into either the clean fact table or the rejects quarantine table, and aggregated into daily site-level SLA metrics.

---

## Tables

- **Raw table (`raw_requests`)**: Preserves every ingested CSV row verbatim with file lineage metadata (`source_file`, `load_month`, `row_num`, `run_id`, `ingested_at`).
- **Rejects table (`reject_requests`)**: Quarantines rows that fail validation or deduplication checks along with their `reason_code` and `reason_detail`.
- **Run log table (`etl_run_log`)**: Records audit metadata, file SHA-256 hash, row counts, and execution status for each pipeline run.
- **Fact table (`fact_requests`)**: Stores cleaned, normalized, deduplicated service requests enriched with SLA target hours, breach flags, and penalty amounts.
- **Dimension table (`dim_site`)**: Stores canonical site names, priority SLA target hours, hours basis (`CLOCK` or `WORKING`), penalty rates, and monthly caps from `AEFS_requests_targets.csv`.
- **Daily table (`daily_site_metrics`)**: Stores daily request volume, completion counts, SLA compliance percentage, average resolution time, and estimated penalty per site.

---

## Table Schemas

### 1. `raw_requests` (Raw Table)

Stores raw string values exactly as read from each monthly CSV file.

| Column | DuckDB Type | Nullable | Description |
|---|---|---|---|
| `run_id` | `VARCHAR` | NO | UUID identifying the ETL run that ingested this row. |
| `load_month` | `VARCHAR` | NO | Month partition key in `YYYY_MM` format (e.g., `2025_11`). |
| `source_file` | `VARCHAR` | NO | Source CSV filename (e.g., `AEFS_requests_2025_11.csv`). |
| `row_num` | `INTEGER` | NO | 1-based data row index within `source_file`. |
| `req_no` | `VARCHAR` | YES | Raw `REQ_NO` value from CSV. |
| `raised_on` | `VARCHAR` | YES | Raw `RAISED_ON` timestamp string from CSV. |
| `completed_on` | `VARCHAR` | YES | Raw `COMPLETED_ON` timestamp string from CSV. |
| `category` | `VARCHAR` | YES | Raw `CATEGORY` value from CSV. |
| `site` | `VARCHAR` | YES | Raw `SITE` value from CSV. |
| `status` | `VARCHAR` | YES | Raw `STATUS` value from CSV. |
| `source` | `VARCHAR` | YES | Raw `SOURCE` channel value from CSV. |
| `resident` | `VARCHAR` | YES | Raw `RESIDENT` name from CSV. |
| `mobile` | `VARCHAR` | YES | Raw `MOBILE` number string from CSV. |
| `flat` | `VARCHAR` | YES | Raw `FLAT` identifier from CSV. |
| `priority` | `VARCHAR` | YES | Raw `PRIORITY` value from CSV. |
| `ingested_at` | `TIMESTAMP` | NO | UTC timestamp when the row was loaded into `raw_requests`. |

### 2. `reject_requests` (Rejects Table)

Quarantines rows that fail data-quality or deduplication checks, keeping full context for remediation.

| Column | DuckDB Type | Nullable | Description |
|---|---|---|---|
| `reject_id` | `VARCHAR` | NO | Primary key (`<load_month>:<row_num>:<reason_code>`). |
| `run_id` | `VARCHAR` | NO | UUID identifying the ETL run that flagged this row. |
| `load_month` | `VARCHAR` | NO | Month partition key in `YYYY_MM` format. |
| `source_file` | `VARCHAR` | NO | Source CSV filename. |
| `row_num` | `INTEGER` | NO | 1-based data row index within `source_file`. |
| `reason_code` | `VARCHAR` | NO | Standardized row-check failure code (see [Row-Check Reason Codes](#row-check-reason-codes)). |
| `reason_detail` | `VARCHAR` | YES | Human-readable context explaining the specific check failure. |
| `req_no` | `VARCHAR` | YES | Raw `REQ_NO` value. |
| `raised_on` | `VARCHAR` | YES | Raw `RAISED_ON` value. |
| `completed_on` | `VARCHAR` | YES | Raw `COMPLETED_ON` value. |
| `category` | `VARCHAR` | YES | Raw `CATEGORY` value. |
| `site` | `VARCHAR` | YES | Raw `SITE` value. |
| `status` | `VARCHAR` | YES | Raw `STATUS` value. |
| `source` | `VARCHAR` | YES | Raw `SOURCE` value. |
| `resident` | `VARCHAR` | YES | Raw `RESIDENT` value. |
| `mobile` | `VARCHAR` | YES | Raw `MOBILE` value. |
| `flat` | `VARCHAR` | YES | Raw `FLAT` value. |
| `priority` | `VARCHAR` | YES | Raw `PRIORITY` value. |
| `rejected_at` | `TIMESTAMP` | NO | UTC timestamp when the row was quarantined. |

### 3. `etl_run_log` (Run Log Table)

Tracks every execution of the monthly loader for lineage, observability, and repeat-load detection.

| Column | DuckDB Type | Nullable | Description |
|---|---|---|---|
| `run_id` | `VARCHAR` | NO | Primary key UUID for the pipeline run. |
| `load_month` | `VARCHAR` | NO | Month partition key in `YYYY_MM` format. |
| `source_file` | `VARCHAR` | NO | Filename processed in this run. |
| `file_hash` | `VARCHAR` | NO | SHA-256 hex digest of the source CSV file. |
| `started_at` | `TIMESTAMP` | NO | UTC timestamp when the run began. |
| `finished_at` | `TIMESTAMP` | YES | UTC timestamp when the run completed. |
| `status` | `VARCHAR` | NO | Run outcome (`RUNNING`, `SUCCESS`, `NO_CHANGE`, `FAILED`). |
| `rows_read` | `INTEGER` | NO | Total rows read from the source CSV. |
| `rows_loaded` | `INTEGER` | NO | Number of clean rows inserted into `fact_requests`. |
| `rows_rejected` | `INTEGER` | NO | Number of rows routed to `reject_requests`. |
| `error_message` | `VARCHAR` | YES | Error details if `status = 'FAILED'`, otherwise `NULL`. |

### 4. `dim_site` (Dimension Table)

Reference dimension loaded from `AEFS_requests_targets.csv` defining SLA targets and penalty rules per site.

| Column | DuckDB Type | Nullable | Description |
|---|---|---|---|
| `site_key` | `VARCHAR` | NO | Primary key slug/identifier for the canonical site (e.g., `ARAVALI_HEIGHTS`). |
| `site_name` | `VARCHAR` | NO | Canonical uppercase site name (e.g., `ARAVALI HEIGHTS`). |
| `p1_hrs` | `INTEGER` | NO | SLA target resolution window in hours for `P1` requests. |
| `p2_hrs` | `INTEGER` | NO | SLA target resolution window in hours for `P2` requests. |
| `p3_hrs` | `INTEGER` | NO | SLA target resolution window in hours for `P3` requests. |
| `hours_basis` | `VARCHAR` | NO | SLA calculation basis (`CLOCK` for 24x7 hours or `WORKING` for business hours). |
| `p1_rate` | `DOUBLE` | NO | Penalty rate in INR per breached `P1` request. |
| `p2_rate` | `DOUBLE` | NO | Penalty rate in INR per breached `P2` request. |
| `p3_rate` | `DOUBLE` | NO | Penalty rate in INR per breached `P3` request. |
| `monthly_cap_rs` | `DOUBLE` | NO | Maximum monthly penalty cap in INR for the site. |
| `updated_at` | `TIMESTAMP` | NO | UTC timestamp when the dimension record was last upserted. |

### 5. `fact_requests` (Fact Table)

Clean, deduplicated service requests joined with `dim_site` SLA definitions.

| Column | DuckDB Type | Nullable | Description |
|---|---|---|---|
| `req_no` | `VARCHAR` | NO | Primary key unique request identifier (e.g., `AE102004`). |
| `load_month` | `VARCHAR` | NO | Month partition key in `YYYY_MM` format. |
| `raised_on` | `TIMESTAMP` | NO | Normalized UTC/local timestamp when the request was raised. |
| `completed_on` | `TIMESTAMP` | YES | Normalized timestamp when completed (`NULL` if not completed). |
| `category_raw` | `VARCHAR` | NO | Original trimmed `CATEGORY` string. |
| `category_norm` | `VARCHAR` | NO | Standardized category group (e.g., `PLUMBING`, `ELECTRICAL`, `LIFT`). |
| `site_key` | `VARCHAR` | NO | Foreign key referencing `dim_site.site_key`. |
| `site_name` | `VARCHAR` | NO | Canonical site name matching `dim_site.site_name`. |
| `status` | `VARCHAR` | NO | Uppercase normalized status (`COMPLETED`, `OPEN`, `ON HOLD`, `ASSIGNED`). |
| `source` | `VARCHAR` | NO | Uppercase normalized intake channel (`HELPDESK`, `SITE OFFICE`, `APP`). |
| `resident` | `VARCHAR` | NO | Trimmed resident name. |
| `mobile` | `VARCHAR` | NO | Validated 10-digit mobile number. |
| `flat_raw` | `VARCHAR` | NO | Original trimmed `FLAT` string. |
| `tower` | `VARCHAR` | YES | Extracted tower identifier (`NULL` for `COMMON` area requests). |
| `unit_no` | `VARCHAR` | YES | Extracted flat/unit number (`NULL` for `COMMON` area requests). |
| `is_common_area` | `BOOLEAN` | NO | `TRUE` when `FLAT = 'COMMON'`, otherwise `FALSE`. |
| `priority_raw` | `VARCHAR` | NO | Original trimmed `PRIORITY` string before mapping. |
| `priority` | `VARCHAR` | NO | Canonical priority tier (`P1`, `P2`, or `P3`). |
| `sla_target_hrs` | `INTEGER` | NO | Applicable SLA threshold in hours from `dim_site`. |
| `resolution_hrs` | `DOUBLE` | YES | Elapsed hours between `raised_on` and `completed_on` (`NULL` if open). |
| `sla_breached` | `BOOLEAN` | NO | `TRUE` if `resolution_hrs > sla_target_hrs`, otherwise `FALSE`. |
| `penalty_rs` | `DOUBLE` | NO | Applicable per-request penalty in INR when `sla_breached` is `TRUE`. |
| `run_id` | `VARCHAR` | NO | ETL `run_id` that loaded this record. |
| `loaded_at` | `TIMESTAMP` | NO | UTC timestamp when the record was written to `fact_requests`. |

### 6. `daily_site_metrics` (Daily Table)

Daily operational and SLA KPI rollups per site, recomputed deterministically from `fact_requests`.

| Column | DuckDB Type | Nullable | Description |
|---|---|---|---|
| `metric_date` | `DATE` | NO | Calendar date derived from `CAST(raised_on AS DATE)` (part of composite PK). |
| `load_month` | `VARCHAR` | NO | Month partition key in `YYYY_MM` format. |
| `site_key` | `VARCHAR` | NO | Foreign key referencing `dim_site.site_key` (part of composite PK). |
| `site_name` | `VARCHAR` | NO | Canonical site name. |
| `total_requests` | `INTEGER` | NO | Total valid requests raised on `metric_date` for the site. |
| `completed_requests` | `INTEGER` | NO | Count of requests with `status = 'COMPLETED'`. |
| `open_requests` | `INTEGER` | NO | Count of requests with status `OPEN`, `ON HOLD`, or `ASSIGNED`. |
| `p1_count` | `INTEGER` | NO | Count of `P1` requests. |
| `p2_count` | `INTEGER` | NO | Count of `P2` requests. |
| `p3_count` | `INTEGER` | NO | Count of `P3` requests. |
| `sla_breached_count` | `INTEGER` | NO | Count of requests where `sla_breached = TRUE`. |
| `sla_compliance_pct` | `DOUBLE` | YES | Percentage of completed requests resolved within SLA (`NULL` if zero completed). |
| `avg_resolution_hrs` | `DOUBLE` | YES | Mean `resolution_hrs` across completed requests (`NULL` if zero completed). |
| `estimated_penalty_rs` | `DOUBLE` | NO | Sum of `penalty_rs` for breached requests on `metric_date`. |
| `updated_at` | `TIMESTAMP` | NO | UTC timestamp when the daily aggregate row was computed. |

---

## Row-Check Reason Codes

Every row failing validation is routed to `reject_requests` with one of the reason codes below:

- `MISSING_REQ_NO`: Request number (`REQ_NO`) is null or blank.
- `DUPLICATE_REQ_NO`: Request number (`REQ_NO`) appears more than once in the batch or already exists in `fact_requests`.
- `TEST_RECORD`: Row is a synthetic test entry (`CATEGORY = 'TEST'` or `RESIDENT = 'TEST TEST'`).
- `MISSING_SITE`: Site name (`SITE`) is null or blank and cannot be linked to a facility.
- `UNKNOWN_SITE`: Site name (`SITE`) does not match any canonical site or known alias in `dim_site`.
- `INVALID_RAISED_ON`: Raised timestamp (`RAISED_ON`) is missing or cannot be parsed into a valid datetime.
- `INVALID_COMPLETED_ON`: Completed timestamp (`COMPLETED_ON`) is populated but cannot be parsed into a valid datetime.
- `COMPLETED_BEFORE_RAISED`: Completed timestamp (`COMPLETED_ON`) is earlier than raised timestamp (`RAISED_ON`).
- `MISSING_COMPLETED_ON`: Status is `COMPLETED` but the `COMPLETED_ON` timestamp is missing.
- `COMPLETED_ON_NON_CLOSED`: `COMPLETED_ON` is populated even though status is not `COMPLETED`.
- `MISSING_PRIORITY`: Priority (`PRIORITY`) is null or blank, preventing SLA tier assignment.
- `UNKNOWN_PRIORITY`: Priority (`PRIORITY`) is not a recognized tier or alias (`P1`, `P2`, `P3`, `Urgent`, `High`).
- `INVALID_STATUS`: Status (`STATUS`) is missing or outside the allowed values (`COMPLETED`, `OPEN`, `ON HOLD`, `ASSIGNED`).
- `INVALID_MOBILE`: Mobile number (`MOBILE`) does not match a valid 10-digit numeric phone number.

---

## Normalization Rules

Before rows enter `fact_requests`, non-rejecting data variations observed in the AEFS CSVs are standardized:

- **Site Aliases**: `GROVE` -> `THE GROVE`, `PALM COURT S-65` -> `PALM COURT`, `Aravali Hts S-57` -> `ARAVALI HEIGHTS`.
- **Priority Aliases**: `Urgent` -> `P1`, `High` -> `P2` (case-insensitive).
- **Status Casing**: `STATUS` is trimmed and uppercased (`completed` -> `COMPLETED`, `on hold` -> `ON HOLD`).
- **Timestamp Parsing**: Supports `DD-MM-YYYY HH:MM`, `DD/MM/YY hh:mm AM/PM`, and ISO-8601 `YYYY-MM-DDTHH:MM:SS`.
- **Category Standardization**: Variant labels (`Tap leak`, `PLUMBING - LEAKAGE`, `MCB tripping`, `ELECTRICAL - NO POWER IN FLAT`, `Lift stuck`, `LIFT NOT WORKING`, mixed-case labels) map to canonical categories (`PLUMBING`, `ELECTRICAL`, `LIFT`, etc.) while preserving `category_raw`.
- **Flat Parsing**: Formats like `T8-804`, `9-402`, and `Tower 8 / 1404` are parsed into `tower` and `unit_no`; `COMMON` sets `is_common_area = TRUE`.

---

## Idempotency & Repeat-Load Strategy

Loading the same month CSV more than once must leave all warehouse data tables unchanged:

1. Each monthly load runs inside an explicit DuckDB transaction (`BEGIN TRANSACTION` ... `COMMIT` / `ROLLBACK`).
2. `dim_site` is upserted idempotently from `AEFS_requests_targets.csv` keyed on `site_key`.
3. Existing rows for the target `load_month` are deleted from `raw_requests`, `reject_requests`, `fact_requests`, and `daily_site_metrics` before inserting the freshly parsed partition (replace-by-partition).
4. `etl_run_log` records every execution (`SUCCESS` on initial/updated load, `NO_CHANGE` if the same `file_hash` was already loaded for that `load_month`), providing a complete audit trail while keeping row counts in `raw_requests`, `reject_requests`, `dim_site`, `fact_requests`, and `daily_site_metrics` identical across repeat loads.
