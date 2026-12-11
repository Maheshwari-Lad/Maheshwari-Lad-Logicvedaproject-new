
-- One row represents one unique complaint category

CREATE TABLE IF NOT EXISTS dim_category (
    category_key VARCHAR PRIMARY KEY,
    category_norm VARCHAR NOT NULL UNIQUE,
    alias_count INTEGER NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
