
BEGIN;

UPDATE accidents
SET latitude = NULL
WHERE latitude NOT BETWEEN -90 AND 90;

UPDATE accidents
SET longitude = NULL
WHERE longitude NOT BETWEEN -180 AND 180;

-- Rows with no country violate the required-field contract and should not be
-- persisted. New events are routed to crashes.dlq by the upstream pipeline.
DELETE FROM accidents
WHERE country IS NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'accidents'::regclass
          AND conname = 'chk_accidents_latitude'
    ) THEN
        IF EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conrelid = 'accidents'::regclass
              AND conname = 'accidents_latitude_check'
        ) THEN
            ALTER TABLE accidents
                RENAME CONSTRAINT accidents_latitude_check TO chk_accidents_latitude;
        ELSE
            ALTER TABLE accidents
                ADD CONSTRAINT chk_accidents_latitude
                CHECK (latitude BETWEEN -90 AND 90) NOT VALID;
        END IF;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'accidents'::regclass
          AND conname = 'chk_accidents_longitude'
    ) THEN
        IF EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conrelid = 'accidents'::regclass
              AND conname = 'accidents_longitude_check'
        ) THEN
            ALTER TABLE accidents
                RENAME CONSTRAINT accidents_longitude_check TO chk_accidents_longitude;
        ELSE
            ALTER TABLE accidents
                ADD CONSTRAINT chk_accidents_longitude
                CHECK (longitude BETWEEN -180 AND 180) NOT VALID;
        END IF;
    END IF;
END;
$$;

ALTER TABLE accidents VALIDATE CONSTRAINT chk_accidents_latitude;
ALTER TABLE accidents VALIDATE CONSTRAINT chk_accidents_longitude;
ALTER TABLE accidents ALTER COLUMN country SET NOT NULL;

COMMIT;
