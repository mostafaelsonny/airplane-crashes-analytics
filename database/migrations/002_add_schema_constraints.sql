
ALTER TABLE accidents
    ALTER COLUMN country SET NOT NULL;

ALTER TABLE accidents
    ADD CONSTRAINT chk_accidents_latitude
    CHECK (latitude BETWEEN -90 AND 90);

ALTER TABLE accidents
    ADD CONSTRAINT chk_accidents_longitude
    CHECK (longitude BETWEEN -180 AND 180);
