CREATE DATABASE IF NOT EXISTS greenhouse_master;
USE greenhouse_master;

CREATE TABLE IF NOT EXISTS master_crop (
    crop_id VARCHAR(20) PRIMARY KEY,
    crop_name VARCHAR(100) NOT NULL,
    ph_min DOUBLE NOT NULL,
    ph_max DOUBLE NOT NULL,
    ec_min DOUBLE NOT NULL,
    ec_max DOUBLE NOT NULL,
    water_temp_min DOUBLE NOT NULL,
    water_temp_max DOUBLE NOT NULL,
    air_temp_min DOUBLE NOT NULL,
    air_temp_max DOUBLE NOT NULL,
    humidity_min DOUBLE NOT NULL,
    humidity_max DOUBLE NOT NULL
);

CREATE TABLE IF NOT EXISTS master_zone (
    zone_id VARCHAR(20) PRIMARY KEY,
    crop_id VARCHAR(20) NOT NULL,
    zone_name VARCHAR(100) NOT NULL,
    tank_capacity_l DOUBLE NOT NULL DEFAULT 200.0,
    CONSTRAINT fk_zone_crop FOREIGN KEY (crop_id) REFERENCES master_crop(crop_id)
);

-- Seed data tanaman hidroponik (termasuk profil ambang batas Topik 3 Varian A)
INSERT INTO master_crop (
    crop_id, crop_name,
    ph_min, ph_max,
    ec_min, ec_max,
    water_temp_min, water_temp_max,
    air_temp_min, air_temp_max,
    humidity_min, humidity_max
) VALUES
    ('CROP-LET', 'Selada Romaine', 5.5, 6.5, 1.2, 2.4, 18.0, 24.0, 18.0, 26.0, 50.0, 75.0),
    ('CROP-BAS', 'Basil Manis',    5.5, 6.5, 1.0, 2.0, 19.0, 25.0, 20.0, 28.0, 50.0, 70.0),
    ('CROP-STR', 'Stroberi',       5.5, 6.2, 1.0, 1.8, 16.0, 22.0, 16.0, 24.0, 60.0, 80.0),
    ('CROP-TOM', 'Tomat Ceri',     5.8, 6.8, 2.0, 3.5, 18.0, 25.0, 20.0, 30.0, 55.0, 75.0)
ON DUPLICATE KEY UPDATE
    crop_name = VALUES(crop_name),
    ph_min = VALUES(ph_min),
    ph_max = VALUES(ph_max),
    ec_min = VALUES(ec_min),
    ec_max = VALUES(ec_max),
    water_temp_min = VALUES(water_temp_min),
    water_temp_max = VALUES(water_temp_max),
    air_temp_min = VALUES(air_temp_min),
    air_temp_max = VALUES(air_temp_max),
    humidity_min = VALUES(humidity_min),
    humidity_max = VALUES(humidity_max);

-- Seed data 8 zona/bed (BED-01 s.d. BED-08)
INSERT INTO master_zone (zone_id, crop_id, zone_name, tank_capacity_l) VALUES
    ('BED-01', 'CROP-LET', 'Bed Hidroponik 01 (Drift Zone)', 200.0),
    ('BED-02', 'CROP-LET', 'Bed Hidroponik 02 (Drift Zone)', 200.0),
    ('BED-03', 'CROP-BAS', 'Bed Hidroponik 03 (Drift Zone)', 250.0),
    ('BED-04', 'CROP-STR', 'Bed Hidroponik 04 (Drift Zone)', 250.0),
    ('BED-05', 'CROP-LET', 'Bed Hidroponik 05', 200.0),
    ('BED-06', 'CROP-BAS', 'Bed Hidroponik 06', 250.0),
    ('BED-07', 'CROP-STR', 'Bed Hidroponik 07', 250.0),
    ('BED-08', 'CROP-TOM', 'Bed Hidroponik 08', 300.0)
ON DUPLICATE KEY UPDATE
    crop_id = VALUES(crop_id),
    zone_name = VALUES(zone_name),
    tank_capacity_l = VALUES(tank_capacity_l);