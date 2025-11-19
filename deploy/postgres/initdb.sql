CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    service_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS services (
    service_id TEXT NOT NULL,
    ts TIMESTAMP NOT NULL,

    p95_ms NUMERIC,
    err_rate NUMERIC,
    rps NUMERIC,
    region TEXT,
    version TEXT,

    status TEXT NOT NULL DEFAULT 'ACTIVE',

    p95_ms_5 NUMERIC,
    p95_ms_10 NUMERIC,
    p95_ms_15 NUMERIC,

    err_rate_5 NUMERIC,
    err_rate_10 NUMERIC,
    err_rate_15 NUMERIC,

    rps_5 NUMERIC,
    rps_10 NUMERIC,
    rps_15 NUMERIC,

    PRIMARY KEY (service_id, ts)
);

CREATE TABLE IF NOT EXISTS policy_config (
    id SERIAL PRIMARY KEY,
    threshold NUMERIC NOT NULL DEFAULT 1,
    n INT NOT NULL DEFAULT 10,
    m INT NOT NULL DEFAULT 10
);

INSERT INTO policy_config (id, threshold, n, m)
VALUES (1, 1, 10, 10)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS policy_alerts (
    id SERIAL PRIMARY KEY,
    service_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    score NUMERIC NOT NULL,
    ts TIMESTAMP NOT NULL DEFAULT now()
);
