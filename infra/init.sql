-- Phase 1 bootstrap, not a migration engine. Reapplication preserves existing data.
BEGIN;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id BIGINT PRIMARY KEY CHECK (customer_id > 0),
    age SMALLINT NOT NULL CHECK (age >= 0),
    region TEXT NOT NULL CHECK (region IN ('Cairo', 'Alex', 'Delta', 'UpperEgypt')),
    plan_type TEXT NOT NULL CHECK (plan_type IN ('Basic', 'Plus', 'Premium')),
    contract_type TEXT NOT NULL CHECK (contract_type IN ('Monthly', 'Annual')),
    tenure_months INTEGER NOT NULL CHECK (tenure_months >= 0),
    monthly_fee NUMERIC(12, 2) NOT NULL
        CHECK (monthly_fee >= 0 AND monthly_fee < 'Infinity'::numeric),
    autopay SMALLINT NOT NULL CHECK (autopay IN (0, 1)),
    churned SMALLINT NOT NULL CHECK (churned IN (0, 1))
);

-- Silver/warehouse grain: one aggregated customer-day, not one source event.
-- These names retain the source measures: usage/data/support/late are daily sums.
CREATE TABLE IF NOT EXISTS raw.daily_activity (
    customer_id BIGINT NOT NULL REFERENCES raw.customers(customer_id),
    activity_date DATE NOT NULL,
    usage_minutes DOUBLE PRECISION NOT NULL
        CHECK (usage_minutes >= 0 AND usage_minutes < 'Infinity'::float8),
    data_gb DOUBLE PRECISION NOT NULL
        CHECK (data_gb >= 0 AND data_gb < 'Infinity'::float8),
    support_call INTEGER NOT NULL CHECK (support_call >= 0),
    late_payment INTEGER NOT NULL CHECK (late_payment >= 0),
    event_count INTEGER NOT NULL CHECK (event_count > 0),
    PRIMARY KEY (customer_id, activity_date),
    CHECK (support_call <= event_count AND late_payment <= event_count)
);
CREATE INDEX IF NOT EXISTS daily_activity_date_idx
    ON raw.daily_activity(activity_date);

CREATE TABLE IF NOT EXISTS raw.live_events (
    event_id TEXT PRIMARY KEY CHECK (length(event_id) > 0),
    customer_id BIGINT NOT NULL REFERENCES raw.customers(customer_id),
    event_type TEXT NOT NULL CHECK (event_type IN ('usage', 'support', 'late_payment')),
    usage_minutes DOUBLE PRECISION NOT NULL
        CHECK (usage_minutes >= 0 AND usage_minutes < 'Infinity'::float8),
    data_gb DOUBLE PRECISION NOT NULL
        CHECK (data_gb >= 0 AND data_gb < 'Infinity'::float8),
    created_at TIMESTAMPTZ NOT NULL,
    support_call SMALLINT NOT NULL CHECK (support_call IN (0, 1)),
    late_payment SMALLINT NOT NULL CHECK (late_payment IN (0, 1)),
    CHECK (support_call = CASE WHEN event_type = 'support' THEN 1 ELSE 0 END),
    CHECK (late_payment = CASE WHEN event_type = 'late_payment' THEN 1 ELSE 0 END)
);
CREATE INDEX IF NOT EXISTS live_events_customer_time_idx
    ON raw.live_events(customer_id, created_at);

CREATE TABLE IF NOT EXISTS serving.predictions (
    customer_id BIGINT PRIMARY KEY REFERENCES raw.customers(customer_id),
    churn_probability DOUBLE PRECISION NOT NULL
        CHECK (churn_probability >= 0 AND churn_probability <= 1),
    risk_level TEXT NOT NULL CHECK (risk_level IN ('Low', 'Medium', 'High')),
    model_version TEXT NOT NULL CHECK (length(model_version) > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (risk_level = CASE
        WHEN churn_probability < 0.30 THEN 'Low'
        WHEN churn_probability < 0.70 THEN 'Medium'
        ELSE 'High' END)
);
CREATE INDEX IF NOT EXISTS predictions_updated_at_idx
    ON serving.predictions(updated_at DESC);
-- analytics.customer_churn_features is created by dbt in the Gold phase.
COMMIT;
