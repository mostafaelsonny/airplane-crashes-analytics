-- Run only against the project development/test database. The statements use
-- the S113-TEST- prefix and remove their own rows at the beginning and end.
\set ON_ERROR_STOP on

\echo === S1-13: clean previous test rows ===
DELETE FROM accidents WHERE event_id LIKE 'S113-TEST-%';

\echo === Insert one event ===
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries
) VALUES (
    'S113-TEST-UPSERT-001', '2024-01-01', '10:00:00', 'Egypt', 'Cairo',
    30.0444, 31.2357, 'Cessna', '172', 'Non-Fatal', 0, 1, 2
);
SELECT event_id, country, fatal_injuries, serious_injuries, minor_injuries
FROM accidents WHERE event_id = 'S113-TEST-UPSERT-001';

\echo === Replay the event with changed values ===
SELECT pg_sleep(0.05);
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries
) VALUES (
    'S113-TEST-UPSERT-001', '2024-01-02', '11:00:00', 'Updated Country', 'Updated City',
    31.0, 32.0, 'Updated Make', 'Updated Model', 'Fatal', 3, 4, 5
)
ON CONFLICT (event_id) DO UPDATE SET
    event_date = EXCLUDED.event_date,
    event_time = EXCLUDED.event_time,
    country = EXCLUDED.country,
    location = EXCLUDED.location,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    aircraft_make = EXCLUDED.aircraft_make,
    aircraft_model = EXCLUDED.aircraft_model,
    injury_severity = EXCLUDED.injury_severity,
    fatal_injuries = EXCLUDED.fatal_injuries,
    serious_injuries = EXCLUDED.serious_injuries,
    minor_injuries = EXCLUDED.minor_injuries,
    updated_at = CURRENT_TIMESTAMP;

DO $$
DECLARE
    event_count INTEGER;
BEGIN
    SELECT COUNT(*)
    INTO event_count
    FROM accidents
    WHERE event_id = 'S113-TEST-UPSERT-001';

    IF event_count <> 1 THEN
        RAISE EXCEPTION 'Expected one row after replay; got %', event_count;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM accidents
        WHERE event_id = 'S113-TEST-UPSERT-001'
          AND country = 'Updated Country'
          AND fatal_injuries = 3
          AND serious_injuries = 4
          AND minor_injuries = 5
          AND updated_at > created_at
    ) THEN
        RAISE EXCEPTION 'Upsert did not update the row and updated_at';
    END IF;
    RAISE NOTICE 'Upsert assertion passed: one row, updated values, updated_at advanced';
END;
$$;

SELECT event_id, country, fatal_injuries, serious_injuries, minor_injuries,
       (updated_at > created_at) AS updated_at_advanced
FROM accidents WHERE event_id = 'S113-TEST-UPSERT-001';

\echo === Insert a 100-row batch ===
INSERT INTO accidents (event_id, event_date, country, fatal_injuries)
SELECT 'S113-TEST-BATCH-' || LPAD(batch_no::TEXT, 3, '0'),
       DATE '2024-01-01' + batch_no,
       'Egypt',
       batch_no % 4
FROM generate_series(1, 100) AS batch_no
ON CONFLICT (event_id) DO UPDATE SET
    event_date = EXCLUDED.event_date,
    country = EXCLUDED.country,
    fatal_injuries = EXCLUDED.fatal_injuries,
    updated_at = CURRENT_TIMESTAMP;

DO $$
DECLARE
    batch_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO batch_count
    FROM accidents
    WHERE event_id LIKE 'S113-TEST-BATCH-%';
    IF batch_count <> 100 THEN
        RAISE EXCEPTION 'Expected 100 batch rows; got %', batch_count;
    END IF;
    RAISE NOTICE '100-row batch assertion passed';
END;
$$;
SELECT COUNT(*) AS batch_row_count
FROM accidents WHERE event_id LIKE 'S113-TEST-BATCH-%';

\echo === Verify negative injury counts are rejected ===
DO $$
BEGIN
    BEGIN
        INSERT INTO accidents (event_id, event_date, country, fatal_injuries)
        VALUES ('S113-TEST-NEGATIVE', DATE '2024-01-01', 'Egypt', -1);
        RAISE EXCEPTION 'Negative injury count was unexpectedly accepted';
    EXCEPTION WHEN check_violation THEN
        RAISE NOTICE 'Negative injury count rejected by CHECK constraint';
    END;
END;
$$;

\echo === Clean up S1-13 test rows ===
DELETE FROM accidents WHERE event_id LIKE 'S113-TEST-%';
