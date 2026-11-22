-- Run with psql -v ON_ERROR_STOP=1. All fixtures are rolled back.
BEGIN;
INSERT INTO raw.customers VALUES
    (9223372036854770000, 35, 'Cairo', 'Basic', 'Monthly', 12, 200, 1, 0);

INSERT INTO raw.daily_activity VALUES
    (9223372036854770000, '2026-11-20', 100, 2, 2, 0, 3);
INSERT INTO raw.daily_activity VALUES
    (9223372036854770000, '2026-11-20', 100, 2, 2, 0, 3)
ON CONFLICT (customer_id, activity_date) DO UPDATE SET
    usage_minutes = EXCLUDED.usage_minutes, data_gb = EXCLUDED.data_gb,
    support_call = EXCLUDED.support_call, late_payment = EXCLUDED.late_payment,
    event_count = EXCLUDED.event_count;

INSERT INTO raw.live_events VALUES
    ('phase1-verification-only', 9223372036854770000, 'support', 0, 0,
     '2026-11-21T10:00:00Z', 1, 0);
INSERT INTO raw.live_events VALUES
    ('phase1-verification-only', 9223372036854770000, 'support', 0, 0,
     '2026-11-21T10:00:00Z', 1, 0)
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO serving.predictions VALUES
    (9223372036854770000, 0.30, 'Medium', 'foundation-test', CURRENT_TIMESTAMP);
INSERT INTO serving.predictions VALUES
    (9223372036854770000, 0.70, 'High', 'foundation-test', CURRENT_TIMESTAMP)
ON CONFLICT (customer_id) DO UPDATE SET
    churn_probability = EXCLUDED.churn_probability,
    risk_level = EXCLUDED.risk_level, model_version = EXCLUDED.model_version,
    updated_at = EXCLUDED.updated_at;

DO $$
BEGIN
    ASSERT (SELECT count(*) FROM raw.daily_activity
            WHERE customer_id = 9223372036854770000) = 1, 'batch replay duplicated';
    ASSERT (SELECT event_count FROM raw.daily_activity
            WHERE customer_id = 9223372036854770000) = 3, 'batch replay inflated totals';
    ASSERT (SELECT count(*) FROM raw.live_events
            WHERE event_id = 'phase1-verification-only') = 1, 'live replay duplicated';
    ASSERT (SELECT risk_level FROM serving.predictions
            WHERE customer_id = 9223372036854770000) = 'High', 'prediction upsert failed';
    BEGIN
        INSERT INTO raw.customers VALUES
            (9223372036854770000, 35, 'Cairo', 'Basic', 'Monthly', 12, 200, 1, 0);
        RAISE EXCEPTION 'duplicate customer accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO raw.daily_activity VALUES
            (9223372036854770001, '2026-11-20', 1, 1, 0, 0, 1);
        RAISE EXCEPTION 'orphan customer accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        UPDATE serving.predictions SET risk_level = 'Low'
            WHERE customer_id = 9223372036854770000;
        RAISE EXCEPTION 'incorrect risk boundary accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE serving.predictions SET churn_probability = 'NaN'
            WHERE customer_id = 9223372036854770000;
        RAISE EXCEPTION 'NaN probability accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE raw.live_events SET support_call = 0
            WHERE event_id = 'phase1-verification-only';
        RAISE EXCEPTION 'incorrect derived flag accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE raw.daily_activity SET usage_minutes = 'Infinity'
            WHERE customer_id = 9223372036854770000;
        RAISE EXCEPTION 'infinite usage accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    RAISE NOTICE 'PASS: replay keys, FKs, risk boundaries, finite values and flags';
END $$;
ROLLBACK;
