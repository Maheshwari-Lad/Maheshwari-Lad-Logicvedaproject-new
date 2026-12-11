-- Holds daily site-level operational KPIs, SLA compliance percentages, average resolution times, and estimated penalties rolled up from fact_requests.
-- Grain: One row per calendar raised date and canonical facility site (metric_date, site_key).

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
