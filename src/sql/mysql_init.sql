-- =====================================================================
-- MySQL Master Data Initialization (Topik 3 Varian A: Greenhouse Hidroponik)
-- Database: greenhouse_master
-- =====================================================================

CREATE DATABASE IF NOT EXISTS greenhouse_master;
USE greenhouse_master;

-- 1. Tabel Master Jenis Tanaman & Ambang Batas Optimal
CREATE TABLE IF NOT EXISTS master_crops (
    crop_id VARCHAR(20) PRIMARY KEY,
    crop_name VARCHAR(100) NOT NULL,
    ph_min DECIMAL(4,2) NOT NULL,
    ph_max DECIMAL(4,2) NOT NULL,
    ec_min DECIMAL(4,2) NOT NULL,
    ec_max DECIMAL(4,2) NOT NULL,
    water_temp_min DECIMAL(4,2) NOT NULL,
    water_temp_max DECIMAL(4,2) NOT NULL,
    air_temp_min DECIMAL(4,2) NOT NULL,
    air_temp_max DECIMAL(4,2) NOT NULL,
    humidity_min DECIMAL(5,2) NOT NULL,
    humidity_max DECIMAL(5,2) NOT NULL
);

-- 2. Tabel Master Zona / Bed Hidroponik
CREATE TABLE IF NOT EXISTS master_zones (
    zone_id VARCHAR(20) PRIMARY KEY,
    zone_name VARCHAR(100) NOT NULL,
    crop_id VARCHAR(20) NOT NULL,
    capacity_holes INT DEFAULT 40,
    CONSTRAINT fk_zone_crop FOREIGN KEY (crop_id) REFERENCES master_crops(crop_id)
);

-- 3. Tabel Master Perangkat (20 Perangkat sesuai simulator.py)
CREATE TABLE IF NOT EXISTS master_devices (
    device_id VARCHAR(30) PRIMARY KEY,
    device_type ENUM('nutrient', 'climate', 'pump') NOT NULL,
    zone_id VARCHAR(20) NOT NULL,
    manufacturer VARCHAR(50) DEFAULT 'Atlas/Sensirion',
    is_active BOOLEAN DEFAULT TRUE,
    CONSTRAINT fk_device_zone FOREIGN KEY (zone_id) REFERENCES master_zones(zone_id)
);

-- 4. Tabel Log Audit Data Quality (Menyimpan hasil deteksi ETL Pandas)
CREATE TABLE IF NOT EXISTS dq_audit_logs (
    audit_id INT AUTO_INCREMENT PRIMARY KEY,
    run_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_batch VARCHAR(100) NOT NULL,
    total_raw_records INT NOT NULL,
    total_clean_records INT NOT NULL,
    total_dirty_caught INT NOT NULL,
    caught_out_of_range INT DEFAULT 0,
    caught_missing_null INT DEFAULT 0,
    caught_inconsistent_timestamp INT DEFAULT 0,
    caught_duplicate INT DEFAULT 0
);

-- =====================================================================
-- SEED DATA (Mengacu pada rentang standar TOPIK-3.md & simulator.py)
-- =====================================================================

INSERT INTO master_crops (
    crop_id, crop_name, ph_min, ph_max, ec_min, ec_max,
    water_temp_min, water_temp_max, air_temp_min, air_temp_max,
    humidity_min, humidity_max
) VALUES
('CROP-LET', 'Selada Romaine', 5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00),
('CROP-PAK', 'Pakcoy Hijau',   5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00),
('CROP-SPN', 'Bayam Hidroponik', 5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00),
('CROP-KAL', 'Kale Curly',     5.50, 6.50, 1.20, 2.40, 18.00, 26.00, 18.00, 30.00, 50.00, 80.00);

INSERT INTO master_zones (zone_id, zone_name, crop_id, capacity_holes) VALUES
('BED-01', 'Bed Hidroponik 01 - Blok Utara', 'CROP-LET', 48),
('BED-02', 'Bed Hidroponik 02 - Blok Utara', 'CROP-LET', 48),
('BED-03', 'Bed Hidroponik 03 - Blok Timur', 'CROP-PAK', 48),
('BED-04', 'Bed Hidroponik 04 - Blok Timur', 'CROP-PAK', 48),
('BED-05', 'Bed Hidroponik 05 - Blok Selatan', 'CROP-SPN', 40),
('BED-06', 'Bed Hidroponik 06 - Blok Selatan', 'CROP-SPN', 40),
('BED-07', 'Bed Hidroponik 07 - Blok Barat', 'CROP-KAL', 40),
('BED-08', 'Bed Hidroponik 08 - Blok Barat', 'CROP-KAL', 40);

-- 8 Sensor Larutan Nutrisi
INSERT INTO master_devices (device_id, device_type, zone_id) VALUES
('BED-01-NUT', 'nutrient', 'BED-01'),
('BED-02-NUT', 'nutrient', 'BED-02'),
('BED-03-NUT', 'nutrient', 'BED-03'),
('BED-04-NUT', 'nutrient', 'BED-04'),
('BED-05-NUT', 'nutrient', 'BED-05'),
('BED-06-NUT', 'nutrient', 'BED-06'),
('BED-07-NUT', 'nutrient', 'BED-07'),
('BED-08-NUT', 'nutrient', 'BED-08');

-- 8 Sensor Iklim Mikro
INSERT INTO master_devices (device_id, device_type, zone_id) VALUES
('BED-01-CLM', 'climate', 'BED-01'),
('BED-02-CLM', 'climate', 'BED-02'),
('BED-03-CLM', 'climate', 'BED-03'),
('BED-04-CLM', 'climate', 'BED-04'),
('BED-05-CLM', 'climate', 'BED-05'),
('BED-06-CLM', 'climate', 'BED-06'),
('BED-07-CLM', 'climate', 'BED-07'),
('BED-08-CLM', 'climate', 'BED-08');

-- 4 Pompa Dosing / Sirkulasi
INSERT INTO master_devices (device_id, device_type, zone_id) VALUES
('PUMP-01', 'pump', 'BED-01'),
('PUMP-02', 'pump', 'BED-02'),
('PUMP-03', 'pump', 'BED-03'),
('PUMP-04', 'pump', 'BED-04');