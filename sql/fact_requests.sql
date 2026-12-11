-- Holds cleaned, normalized, deduplicated AEFS service requests enriched with SLA target hours, resolution duration, breach flags, and penalty amounts.
-- Grain: One row per validated unique service request ticket (req_no).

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
