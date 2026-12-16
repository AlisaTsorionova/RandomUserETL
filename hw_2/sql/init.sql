
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS etl;

CREATE TABLE IF NOT EXISTS raw.api_users (
    batch_id VARCHAR(100) NOT NULL,
    user_uuid UUID NOT NULL,
    payload JSONB NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (batch_id, user_uuid)
);

CREATE TABLE IF NOT EXISTS ods.users (
    id UUID PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    gender VARCHAR(10),
    email VARCHAR(255),
    country VARCHAR(100),
    city VARCHAR(100),
    birth_date DATE,
    registered_at TIMESTAMPTZ,
    batch_id VARCHAR(100) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS etl.processed_batches (
    batch_id VARCHAR(100) PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    rows_received INTEGER NOT NULL,
    rows_inserted INTEGER NOT NULL
);
