"""DuckDB DDL definitions matching docs/design.md."""

from __future__ import annotations

import duckdb

RAW_REQUESTS_DDL = """
CREATE TABLE IF NOT EXISTS raw_requests (
    run_id VARCHAR NOT NULL,
    load_month VARCHAR NOT NULL,
    source_file VARCHAR NOT NULL,
    row_num INTEGER NOT NULL,
    req_no VARCHAR,
    raised_on VARCHAR,
    completed_on VARCHAR,
    category VARCHAR,
    site VARCHAR,
    status VARCHAR,
    source VARCHAR,
    resident VARCHAR,
    mobile VARCHAR,
    flat VARCHAR,
    priority VARCHAR,
    ingested_at TIMESTAMP NOT NULL
);
"""

REJECT_REQUESTS_DDL = """
CREATE TABLE IF NOT EXISTS reject_requests (
    reject_id VARCHAR PRIMARY KEY,
    run_id VARCHAR NOT NULL,
    load_month VARCHAR NOT NULL,
    source_file VARCHAR NOT NULL,
    row_num INTEGER NOT NULL,
    reason_code VARCHAR NOT NULL,
    reason_detail VARCHAR,
    req_no VARCHAR,
    raised_on VARCHAR,
    completed_on VARCHAR,
    category VARCHAR,
    site VARCHAR,
    status VARCHAR,
    source VARCHAR,
    resident VARCHAR,
    mobile VARCHAR,
    flat VARCHAR,
    priority VARCHAR,
    rejected_at TIMESTAMP NOT NULL
);
"""

ETL_RUN_LOG_DDL = """
CREATE TABLE IF NOT EXISTS etl_run_log (
    run_id VARCHAR PRIMARY KEY,
    load_month VARCHAR NOT NULL,
    source_file VARCHAR NOT NULL,
    file_hash VARCHAR NOT NULL,
    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    status VARCHAR NOT NULL,
    rows_read INTEGER NOT NULL,
    rows_loaded INTEGER NOT NULL,
    rows_rejected INTEGER NOT NULL,
    error_message VARCHAR
);
"""

DIM_SITE_DDL = """
CREATE TABLE IF NOT EXISTS dim_site (
    site_key VARCHAR PRIMARY KEY,
    site_name VARCHAR NOT NULL UNIQUE,
    p1_hrs INTEGER NOT NULL,
    p2_hrs INTEGER NOT NULL,
    p3_hrs INTEGER NOT NULL,
    hours_basis VARCHAR NOT NULL,
    p1_rate DOUBLE NOT NULL,
    p2_rate DOUBLE NOT NULL,
    p3_rate DOUBLE NOT NULL,
    monthly_cap_rs DOUBLE NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
"""

FACT_REQUESTS_DDL = """
CREATE TABLE IF NOT EXISTS fact_requests (
    req_no VARCHAR PRIMARY KEY,
    load_month VARCHAR NOT NULL,
    raised_on TIMESTAMP NOT NULL,
    completed_on TIMESTAMP,
    category_raw VARCHAR NOT NULL,
    category_norm VARCHAR NOT NULL,
    site_key VARCHAR NOT NULL,
    site_name VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    source VARCHAR NOT NULL,
    resident VARCHAR NOT NULL,
    mobile VARCHAR NOT NULL,
    flat_raw VARCHAR NOT NULL,
    tower VARCHAR,
    unit_no VARCHAR,
    is_common_area BOOLEAN NOT NULL,
    priority_raw VARCHAR NOT NULL,
    priority VARCHAR NOT NULL,
    sla_target_hrs INTEGER NOT NULL,
    resolution_hrs DOUBLE,
    sla_breached BOOLEAN NOT NULL,
    penalty_rs DOUBLE NOT NULL,
    run_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP NOT NULL
);
"""

DAILY_SITE_METRICS_DDL = """
CREATE TABLE IF NOT EXISTS daily_site_metrics (
    metric_date DATE NOT NULL,
    load_month VARCHAR NOT NULL,
    site_key VARCHAR NOT NULL,
    site_name VARCHAR NOT NULL,
    total_requests INTEGER NOT NULL,
    completed_requests INTEGER NOT NULL,
    open_requests INTEGER NOT NULL,
    p1_count INTEGER NOT NULL,
    p2_count INTEGER NOT NULL,
    p3_count INTEGER NOT NULL,
    sla_breached_count INTEGER NOT NULL,
    sla_compliance_pct DOUBLE,
    avg_resolution_hrs DOUBLE,
    estimated_penalty_rs DOUBLE NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    PRIMARY KEY (metric_date, site_key)
);
"""

ALL_DDLS = (
    RAW_REQUESTS_DDL,
    REJECT_REQUESTS_DDL,
    ETL_RUN_LOG_DDL,
    DIM_SITE_DDL,
    FACT_REQUESTS_DDL,
    DAILY_SITE_METRICS_DDL,
)


def ensure_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Create all warehouse tables if they do not already exist."""
    for ddl in ALL_DDLS:
        conn.execute(ddl)
