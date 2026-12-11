-- Holds canonical facility site definitions, priority SLA target hours, hours basis, penalty rates, and monthly caps from AEFS_requests_targets.csv.
-- Grain: One row per canonical facility site (site_key).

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
