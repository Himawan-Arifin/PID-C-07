import argparse
import json
import os
from datetime import datetime, timezone

import mysql.connector
import pandas as pd
import psycopg2
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from pymongo import MongoClient

load_dotenv()

# Konfigurasi koneksi dari .env
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASSWORD = os.getenv("MONGO_PASSWORD", "changeme_mongo")
MONGO_DB = os.getenv("MONGO_DB", "greenhouse_raw")

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "pid_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "changeme_mysql")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "greenhouse_master")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.getenv("POSTGRES_USER", "dw_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "changeme_dw")
POSTGRES_DB = os.getenv("POSTGRES_DB", "greenhouse_dw")


def parse_mixed_timestamp(val):
    """Menstandarkan berbagai format timestamp (ISO UTC, WIB +07:00, Unix epoch) ke UTC."""
    if pd.isna(val):
        return pd.NaT, True
    if isinstance(val, (int, float)):
        return pd.to_datetime(val, unit="s", utc=True), True
    s = str(val).strip()
    if s.isdigit():
        return pd.to_datetime(int(s), unit="s", utc=True), True
    is_non_standard = not s.endswith("Z")
    ts = pd.to_datetime(s, utc=True, errors="coerce")
    return ts, is_non_standard


def clean_and_audit_dataframe(raw_records: list[dict], master_df: pd.DataFrame | None = None):
    """Membersihkan 4 jenis data kotor sesuai simulator.py dan menghasilkan metrik audit DQ."""
    total_raw = len(raw_records)
    if total_raw == 0:
        return pd.DataFrame(), pd.DataFrame(), {}

    # Flatten payload JSON (device_id, device_type, zone_id, timestamp, data.*)
    rows = []
    for rec in raw_records:
        data_payload = rec.get("data") or {}
        rows.append({
            "device_id": rec.get("device_id"),
            "device_type": rec.get("device_type"),
            "zone_id": rec.get("zone_id"),
            "raw_timestamp": rec.get("timestamp"),
            "ph": data_payload.get("ph"),
            "ec_ms_cm": data_payload.get("ec_ms_cm"),
            "water_temp_c": data_payload.get("water_temp_c"),
            "air_temp_c": data_payload.get("air_temp_c"),
            "humidity_pct": data_payload.get("humidity_pct"),
            "light_lux": data_payload.get("light_lux"),
            "pump_on": data_payload.get("pump_on"),
            "dose_ml": data_payload.get("dose_ml"),
        })

    df = pd.DataFrame(rows)

    # 1. Standardisasi Timestamp (WIB / UTC / Epoch -> UTC)
    parsed_ts = df["raw_timestamp"].apply(parse_mixed_timestamp)
    df["timestamp_utc"] = [item[0] for item in parsed_ts]
    df["is_non_std_ts"] = [item[1] for item in parsed_ts]
    caught_inconsistent_ts = int(df["is_non_std_ts"].sum())

    # 2. Deteksi & Hapus Duplikat berdasarkan (device_id, timestamp_utc)
    dup_mask = df.duplicated(subset=["device_id", "timestamp_utc"], keep="first")
    caught_duplicate = int(dup_mask.sum())
    df = df[~dup_mask].copy()

    # 3. Deteksi Nilai Null pada field wajib masing-masing tipe perangkat
    null_nutrient = (df["device_type"] == "nutrient") & (
        df[["ph", "ec_ms_cm", "water_temp_c"]].isna().any(axis=1)
    )
    null_climate = (df["device_type"] == "climate") & (
        df[["air_temp_c", "humidity_pct", "light_lux"]].isna().any(axis=1)
    )
    null_pump = (df["device_type"] == "pump") & (
        df[["pump_on", "dose_ml"]].isna().any(axis=1)
    )
    null_mask = null_nutrient | null_climate | null_pump | df["timestamp_utc"].isna()
    caught_missing_null = int(null_mask.sum())

    # 4. Deteksi Nilai di Luar Rentang Fisik (Out-of-Range)
    oor_ph = df["ph"].notna() & ((df["ph"] < 0.0) | (df["ph"] > 14.0))
    oor_ec = df["ec_ms_cm"].notna() & ((df["ec_ms_cm"] < 0.0) | (df["ec_ms_cm"] > 10.0))
    oor_wtemp = df["water_temp_c"].notna() & ((df["water_temp_c"] < 0.0) | (df["water_temp_c"] > 50.0))
    oor_atemp = df["air_temp_c"].notna() & ((df["air_temp_c"] < -5.0) | (df["air_temp_c"] > 60.0))
    oor_hum = df["humidity_pct"].notna() & ((df["humidity_pct"] < 0.0) | (df["humidity_pct"] > 100.0))
    oor_dose = df["dose_ml"].notna() & (df["dose_ml"] < 0.0)

    oor_mask = (~null_mask) & (oor_ph | oor_ec | oor_wtemp | oor_atemp | oor_hum | oor_dose)
    caught_out_of_range = int(oor_mask.sum())

    # Pisahkan data kotor ke karantina dan pertahankan data bersih
    dirty_mask = null_mask | oor_mask
    quarantine_df = df[dirty_mask].copy()
    clean_df = df[~dirty_mask].copy()

    # Perkaya dengan Master Data (jika tersedia)
    if master_df is not None and not master_df.empty:
        clean_df = clean_df.merge(master_df, on=["device_id", "zone_id"], how="left")
    else:
        clean_df["crop_id"] = "CROP-LET"
        clean_df["crop_name"] = "Selada Romaine"
        clean_df["ph_min"], clean_df["ph_max"] = 5.50, 6.50
        clean_df["ec_min"], clean_df["ec_max"] = 1.20, 2.40

    # Tandai apakah pembacaan sensor menyimpang dari ambang optimal tanaman
    clean_df["is_ph_alert"] = (clean_df["ph"] < clean_df["ph_min"]) | (clean_df["ph"] > clean_df["ph_max"])
    clean_df["is_ec_alert"] = (clean_df["ec_ms_cm"] < clean_df["ec_min"]) | (clean_df["ec_ms_cm"] > clean_df["ec_max"])

    # Agregasi per Zona per Jam (untuk fact_zone_hourly)
    clean_df["hour_bucket"] = clean_df["timestamp_utc"].dt.floor("h")
    hourly_agg = (
        clean_df.groupby(["zone_id", "crop_id", "hour_bucket"], as_index=False)
        .agg(
            avg_ph=("ph", "mean"),
            avg_ec_ms_cm=("ec_ms_cm", "mean"),
            avg_water_temp_c=("water_temp_c", "mean"),
            avg_air_temp_c=("air_temp_c", "mean"),
            avg_humidity_pct=("humidity_pct", "mean"),
            avg_light_lux=("light_lux", "mean"),
            total_dose_ml=("dose_ml", "sum"),
            pump_activations=("pump_on", lambda s: int(s.fillna(False).astype(bool).sum())),
            alert_count=("is_ph_alert", lambda s: int((s | clean_df.loc[s.index, "is_ec_alert"]).sum())),
            sample_count=("device_id", "count"),
        )
    )

    numeric_cols = [
        "avg_ph", "avg_ec_ms_cm", "avg_water_temp_c",
        "avg_air_temp_c", "avg_humidity_pct", "avg_light_lux", "total_dose_ml"
    ]
    hourly_agg[numeric_cols] = hourly_agg[numeric_cols].round(2)

    audit_summary = {
        "total_raw_records": total_raw,
        "total_clean_records": len(clean_df),
        "total_dirty_caught": caught_out_of_range + caught_missing_null + caught_inconsistent_ts + caught_duplicate,
        "caught_out_of_range": caught_out_of_range,
        "caught_missing_null": caught_missing_null,
        "caught_inconsistent_timestamp": caught_inconsistent_ts,
        "caught_duplicate": caught_duplicate,
    }

    return hourly_agg, quarantine_df, audit_summary


def fetch_mysql_master() -> pd.DataFrame:
    conn = mysql.connector.connect(
        host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER, password=MYSQL_PASSWORD, database=MYSQL_DATABASE
    )
    query = """
        SELECT d.device_id, d.zone_id, z.zone_name, c.crop_id, c.crop_name,
               c.ph_min, c.ph_max, c.ec_min, c.ec_max
        FROM master_devices d
        JOIN master_zones z ON d.zone_id = z.zone_id
        JOIN master_crops c ON z.crop_id = c.crop_id
    """
    df = pd.read_sql(query, conn)
    conn.close()
    return df


def save_audit_to_mysql(source_batch: str, audit: dict):
    conn = mysql.connector.connect(
        host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER, password=MYSQL_PASSWORD, database=MYSQL_DATABASE
    )
    cursor = conn.cursor()
    sql = """
        INSERT INTO dq_audit_logs (
            source_batch, total_raw_records, total_clean_records, total_dirty_caught,
            caught_out_of_range, caught_missing_null, caught_inconsistent_timestamp, caught_duplicate
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    cursor.execute(
        sql,
        (
            source_batch,
            audit["total_raw_records"],
            audit["total_clean_records"],
            audit["total_dirty_caught"],
            audit["caught_out_of_range"],
            audit["caught_missing_null"],
            audit["caught_inconsistent_timestamp"],
            audit["caught_duplicate"],
        ),
    )
    conn.commit()
    cursor.close()
    conn.close()


def load_to_postgres_dw(hourly_agg: pd.DataFrame, master_df: pd.DataFrame):
    """Memuat dimensi dan tabel fakta Star Schema ke PostgreSQL Data Warehouse."""
    if hourly_agg.empty:
        print("[ETL] Tidak ada data bersih untuk dimuat ke Data Warehouse.")
        return

    conn = psycopg2.connect(
        host=POSTGRES_HOST, port=POSTGRES_PORT, user=POSTGRES_USER, password=POSTGRES_PASSWORD, dbname=POSTGRES_DB
    )
    cur = conn.cursor()

    # Pastikan skema Star Schema tersedia (idempotent)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS dim_zone (
            zone_id VARCHAR(20) PRIMARY KEY,
            zone_name VARCHAR(100),
            crop_id VARCHAR(20),
            crop_name VARCHAR(100)
        );
        CREATE TABLE IF NOT EXISTS dim_time (
            time_id TIMESTAMP PRIMARY KEY,
            date_only DATE,
            hour_of_day INT,
            day_of_week INT
        );
        CREATE TABLE IF NOT EXISTS fact_zone_hourly (
            zone_id VARCHAR(20) REFERENCES dim_zone(zone_id),
            time_id TIMESTAMP REFERENCES dim_time(time_id),
            avg_ph NUMERIC(5,2),
            avg_ec_ms_cm NUMERIC(5,2),
            avg_water_temp_c NUMERIC(5,2),
            avg_air_temp_c NUMERIC(5,2),
            avg_humidity_pct NUMERIC(5,2),
            avg_light_lux NUMERIC(8,2),
            total_dose_ml NUMERIC(8,2),
            pump_activations INT,
            alert_count INT,
            sample_count INT,
            PRIMARY KEY (zone_id, time_id)
        );
    """)

    # Upsert dim_zone
    zones = master_df[["zone_id", "zone_name", "crop_id", "crop_name"]].drop_duplicates()
    execute_values(
        cur,
        """
        INSERT INTO dim_zone (zone_id, zone_name, crop_id, crop_name)
        VALUES %s
        ON CONFLICT (zone_id) DO UPDATE SET
            zone_name = EXCLUDED.zone_name,
            crop_id = EXCLUDED.crop_id,
            crop_name = EXCLUDED.crop_name;
        """,
        list(zones.itertuples(index=False, name=None)),
    )

    # Upsert dim_time
    times = pd.DataFrame({"time_id": hourly_agg["hour_bucket"].unique()})
    times["date_only"] = times["time_id"].dt.date
    times["hour_of_day"] = times["time_id"].dt.hour
    times["day_of_week"] = times["time_id"].dt.dayofweek
    execute_values(
        cur,
        """
        INSERT INTO dim_time (time_id, date_only, hour_of_day, day_of_week)
        VALUES %s
        ON CONFLICT (time_id) DO NOTHING;
        """,
        list(times.itertuples(index=False, name=None)),
    )

    # Upsert fact_zone_hourly
    fact_cols = [
        "zone_id", "hour_bucket", "avg_ph", "avg_ec_ms_cm", "avg_water_temp_c",
        "avg_air_temp_c", "avg_humidity_pct", "avg_light_lux", "total_dose_ml",
        "pump_activations", "alert_count", "sample_count"
    ]
    fact_rows = [
        tuple(None if pd.isna(v) else v for v in row)
        for row in hourly_agg[fact_cols].itertuples(index=False, name=None)
    ]
    execute_values(
        cur,
        """
        INSERT INTO fact_zone_hourly (
            zone_id, time_id, avg_ph, avg_ec_ms_cm, avg_water_temp_c,
            avg_air_temp_c, avg_humidity_pct, avg_light_lux, total_dose_ml,
            pump_activations, alert_count, sample_count
        ) VALUES %s
        ON CONFLICT (zone_id, time_id) DO UPDATE SET
            avg_ph = EXCLUDED.avg_ph,
            avg_ec_ms_cm = EXCLUDED.avg_ec_ms_cm,
            avg_water_temp_c = EXCLUDED.avg_water_temp_c,
            avg_air_temp_c = EXCLUDED.avg_air_temp_c,
            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
            avg_light_lux = EXCLUDED.avg_light_lux,
            total_dose_ml = EXCLUDED.total_dose_ml,
            pump_activations = EXCLUDED.pump_activations,
            alert_count = EXCLUDED.alert_count,
            sample_count = EXCLUDED.sample_count;
        """,
        fact_rows,
    )

    conn.commit()
    cur.close()
    conn.close()
    print(f"[ETL] Berhasil memuat {len(fact_rows)} baris agregasi per jam ke PostgreSQL Data Warehouse.")


def run_mongo_etl_pipeline(batch_limit: int = 50000):
    uri = f"mongodb://{MONGO_USER}:{MONGO_PASSWORD}@{MONGO_HOST}:{MONGO_PORT}/?authSource=admin"
    client = MongoClient(uri)
    db = client[MONGO_DB]
    raw_col = db["raw_telemetry"]
    quarantine_col = db["quarantine_telemetry"]

    unprocessed = list(raw_col.find({"_is_processed": False}).limit(batch_limit))
    if not unprocessed:
        print("[ETL] Tidak ada dokumen baru di MongoDB (_is_processed=False).")
        return

    master_df = fetch_mysql_master()
    hourly_agg, quarantine_df, audit = clean_and_audit_dataframe(unprocessed, master_df)

    # Simpan data kotor ke koleksi karantina MongoDB
    if not quarantine_df.empty:
        quarantine_records = quarantine_df.drop(columns=["timestamp_utc"], errors="ignore").to_dict(orient="records")
        quarantine_col.insert_many(quarantine_records)

    # Muat agregasi bersih ke PostgreSQL Data Warehouse & log audit ke MySQL
    load_to_postgres_dw(hourly_agg, master_df)
    save_audit_to_mysql(source_batch=f"mongo_batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}", audit=audit)

    # Tandai dokumen di MongoDB sudah diproses
    doc_ids = [doc["_id"] for doc in unprocessed]
    raw_col.update_many({"_id": {"$in": doc_ids}}, {"$set": {"_is_processed": True}})

    print("[ETL] Ringkasan Audit Data Quality:", json.dumps(audit, indent=2))


def run_dry_run_file(filepath: str):
    """Mode uji lokal tanpa database: membaca file .jsonl dari simulator dan mencetak hasil audit DQ."""
    with open(filepath, "r", encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]

    hourly_agg, quarantine_df, audit = clean_and_audit_dataframe(records)
    print("=== HASIL DRY-RUN ETL & DATA QUALITY ===")
    print(json.dumps(audit, indent=2))
    print("\nContoh 5 baris agregasi per jam (fact_zone_hourly):")
    print(hourly_agg.head(5).to_string(index=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ETL Pandas & Data Quality Pipeline")
    parser.add_argument("--dry-run-file", default=None, help="Path file .jsonl untuk uji lokal tanpa database")
    parser.add_argument("--batch-limit", type=int, default=50000, help="Maksimum dokumen per batch dari MongoDB")
    args = parser.parse_args()

    if args.dry_run_file:
        run_dry_run_file(args.dry_run_file)
    else:
        run_mongo_etl_pipeline(batch_limit=args.batch_limit)