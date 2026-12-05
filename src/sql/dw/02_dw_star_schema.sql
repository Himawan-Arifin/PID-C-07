-- Data warehouse star schema for PID-C-07, Topik 3 Varian A.
-- fact_zone_hourly retains the columns used by src/etl/clean_and_transform.py.

CREATE TABLE IF NOT EXISTS dim_crop (
    crop_id VARCHAR(20) PRIMARY KEY,
    crop_name VARCHAR(100) NOT NULL,
    ph_min NUMERIC(5,2),
    ph_max NUMERIC(5,2),
    ec_min NUMERIC(5,2),
    ec_max NUMERIC(5,2),
    water_temp_min NUMERIC(5,2),
    water_temp_max NUMERIC(5,2),
    air_temp_min NUMERIC(5,2),
    air_temp_max NUMERIC(5,2),
    humidity_min NUMERIC(5,2),
    humidity_max NUMERIC(5,2)
);

CREATE TABLE IF NOT EXISTS dim_zone (
    zone_id VARCHAR(20) PRIMARY KEY,
    zone_name VARCHAR(100),
    crop_id VARCHAR(20),
    crop_name VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_id VARCHAR(30) PRIMARY KEY,
    device_type VARCHAR(20) NOT NULL,
    zone_id VARCHAR(20) NOT NULL REFERENCES dim_zone(zone_id),
    manufacturer VARCHAR(50),
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_id TIMESTAMPTZ PRIMARY KEY,
    date_only DATE NOT NULL,
    hour_of_day SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_zone_hourly (
    zone_id VARCHAR(20) NOT NULL REFERENCES dim_zone(zone_id),
    time_id TIMESTAMPTZ NOT NULL REFERENCES dim_time(time_id),
    avg_ph NUMERIC(5,2),
    avg_ec_ms_cm NUMERIC(5,2),
    avg_water_temp_c NUMERIC(5,2),
    avg_air_temp_c NUMERIC(5,2),
    avg_humidity_pct NUMERIC(5,2),
    avg_light_lux NUMERIC(8,2),
    total_dose_ml NUMERIC(8,2),
    pump_activations INTEGER,
    alert_count INTEGER,
    sample_count INTEGER,
    PRIMARY KEY (zone_id, time_id)
);

CREATE TABLE IF NOT EXISTS fact_zone_window (
    window_type VARCHAR(10) NOT NULL,
    zone_id VARCHAR(20) NOT NULL REFERENCES dim_zone(zone_id),
    time_id TIMESTAMPTZ NOT NULL REFERENCES dim_time(time_id),
    window_end TIMESTAMPTZ NOT NULL,
    avg_ph NUMERIC(7,3),
    avg_ec_ms_cm NUMERIC(7,3),
    avg_water_temp_c NUMERIC(7,3),
    avg_air_temp_c NUMERIC(7,3),
    avg_humidity_pct NUMERIC(7,3),
    avg_light_lux NUMERIC(12,3),
    total_dose_ml NUMERIC(12,3),
    ph_oor_minutes NUMERIC(10,3),
    ec_oor_minutes NUMERIC(10,3),
    sample_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (window_type, zone_id, time_id)
);

CREATE TABLE IF NOT EXISTS fact_recommendation (
    recommendation_id VARCHAR(64) PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL REFERENCES dim_time(time_id),
    zone_id VARCHAR(20) NOT NULL REFERENCES dim_zone(zone_id),
    crop_name VARCHAR(100),
    action VARCHAR(40) NOT NULL,
    recommendation TEXT,
    trigger_metric VARCHAR(40),
    trigger_avg_10m NUMERIC(12,4),
    threshold_limit NUMERIC(12,4),
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ,
    sample_count INTEGER,
    cooldown_seconds INTEGER
);

CREATE TABLE IF NOT EXISTS fact_alert (
    alert_id VARCHAR(64) PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL REFERENCES dim_time(time_id),
    zone_id VARCHAR(20) NOT NULL REFERENCES dim_zone(zone_id),
    crop_name VARCHAR(100),
    metric VARCHAR(40) NOT NULL,
    value NUMERIC(12,4),
    threshold_min NUMERIC(12,4),
    threshold_max NUMERIC(12,4),
    status VARCHAR(30),
    severity VARCHAR(20)
);

CREATE INDEX IF NOT EXISTS idx_fact_hourly_time
    ON fact_zone_hourly (time_id);
CREATE INDEX IF NOT EXISTS idx_fact_window_latest
    ON fact_zone_window (window_type, zone_id, time_id DESC);
CREATE INDEX IF NOT EXISTS idx_fact_recommendation_time
    ON fact_recommendation (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_fact_alert_time
    ON fact_alert (event_time DESC);

INSERT INTO dim_crop (
    crop_id, crop_name, ph_min, ph_max, ec_min, ec_max,
    water_temp_min, water_temp_max, air_temp_min, air_temp_max,
    humidity_min, humidity_max
) VALUES
    ('CROP-LET', 'Selada Romaine', 5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00),
    ('CROP-PAK', 'Pakcoy Hijau', 5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00),
    ('CROP-SPN', 'Bayam Hidroponik', 5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00),
    ('CROP-KAL', 'Kale Curly', 5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00)
ON CONFLICT (crop_id) DO NOTHING;

INSERT INTO dim_zone (zone_id, zone_name, crop_id, crop_name) VALUES
    ('BED-01', 'Bed Hidroponik 01 - Blok Utara', 'CROP-LET', 'Selada Romaine'),
    ('BED-02', 'Bed Hidroponik 02 - Blok Utara', 'CROP-LET', 'Selada Romaine'),
    ('BED-03', 'Bed Hidroponik 03 - Blok Timur', 'CROP-PAK', 'Pakcoy Hijau'),
    ('BED-04', 'Bed Hidroponik 04 - Blok Timur', 'CROP-PAK', 'Pakcoy Hijau'),
    ('BED-05', 'Bed Hidroponik 05 - Blok Selatan', 'CROP-SPN', 'Bayam Hidroponik'),
    ('BED-06', 'Bed Hidroponik 06 - Blok Selatan', 'CROP-SPN', 'Bayam Hidroponik'),
    ('BED-07', 'Bed Hidroponik 07 - Blok Barat', 'CROP-KAL', 'Kale Curly'),
    ('BED-08', 'Bed Hidroponik 08 - Blok Barat', 'CROP-KAL', 'Kale Curly')
ON CONFLICT (zone_id) DO NOTHING;

INSERT INTO dim_device (device_id, device_type, zone_id, manufacturer) VALUES
    ('BED-01-NUT', 'nutrient', 'BED-01', 'Atlas/Sensirion'),
    ('BED-02-NUT', 'nutrient', 'BED-02', 'Atlas/Sensirion'),
    ('BED-03-NUT', 'nutrient', 'BED-03', 'Atlas/Sensirion'),
    ('BED-04-NUT', 'nutrient', 'BED-04', 'Atlas/Sensirion'),
    ('BED-05-NUT', 'nutrient', 'BED-05', 'Atlas/Sensirion'),
    ('BED-06-NUT', 'nutrient', 'BED-06', 'Atlas/Sensirion'),
    ('BED-07-NUT', 'nutrient', 'BED-07', 'Atlas/Sensirion'),
    ('BED-08-NUT', 'nutrient', 'BED-08', 'Atlas/Sensirion'),
    ('BED-01-CLM', 'climate', 'BED-01', 'Atlas/Sensirion'),
    ('BED-02-CLM', 'climate', 'BED-02', 'Atlas/Sensirion'),
    ('BED-03-CLM', 'climate', 'BED-03', 'Atlas/Sensirion'),
    ('BED-04-CLM', 'climate', 'BED-04', 'Atlas/Sensirion'),
    ('BED-05-CLM', 'climate', 'BED-05', 'Atlas/Sensirion'),
    ('BED-06-CLM', 'climate', 'BED-06', 'Atlas/Sensirion'),
    ('BED-07-CLM', 'climate', 'BED-07', 'Atlas/Sensirion'),
    ('BED-08-CLM', 'climate', 'BED-08', 'Atlas/Sensirion'),
    ('PUMP-01', 'pump', 'BED-01', 'Atlas/Sensirion'),
    ('PUMP-02', 'pump', 'BED-02', 'Atlas/Sensirion'),
    ('PUMP-03', 'pump', 'BED-03', 'Atlas/Sensirion'),
    ('PUMP-04', 'pump', 'BED-04', 'Atlas/Sensirion')
ON CONFLICT (device_id) DO NOTHING;
