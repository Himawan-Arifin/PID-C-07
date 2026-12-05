-- Compatibility views for Spark's singular master table names.
-- The canonical MySQL tables remain master_crops and master_zones.

CREATE OR REPLACE VIEW master_crop AS
SELECT
    crop_id,
    crop_name,
    ph_min,
    ph_max,
    ec_min,
    ec_max,
    water_temp_min,
    water_temp_max,
    air_temp_min,
    air_temp_max,
    humidity_min,
    humidity_max
FROM master_crops;

CREATE OR REPLACE VIEW master_zone AS
SELECT zone_id, crop_id, zone_name, capacity_holes
FROM master_zones;
