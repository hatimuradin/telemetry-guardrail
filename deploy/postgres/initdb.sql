CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    service_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS services (
    service_id TEXT PRIMARY KEY,
    ts TIMESTAMP NOT NULL,
    p95_ms NUMERIC,
    err_rate NUMERIC,
    rps NUMERIC,
    region TEXT,
    version TEXT,
    status TEXT NOT NULL DEFAULT 'ACTIVE'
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
