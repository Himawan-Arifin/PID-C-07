import json
import os
import time
import uuid
from datetime import datetime, timezone

import pymysql
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

# ==========================================
# KONFIGURASI ENVIRONMENT
# ==========================================
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")

TOPIC_AGG_5M = os.getenv("KAFKA_TOPIC_AGG_5M", "greenhouse.agg.5m")
TOPIC_AGG_30M = os.getenv("KAFKA_TOPIC_AGG_30M", "greenhouse.agg.30m")
TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS", "greenhouse.alerts")
TOPIC_RECS = os.getenv("KAFKA_TOPIC_RECOMMENDATIONS", "greenhouse.recommendations")

MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "pid_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "changeme_mysql")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "greenhouse_master")

# Default cooldown 15 menit (900 dtk). Ubah ke 60 dtk saat demo/tes cepat via .env
COOLDOWN_SECONDS = int(os.getenv("COOLDOWN_SECONDS", "900"))
LOG_DIR = os.getenv("SPARK_LOG_DIR", "/app/logs/spark")
os.makedirs(LOG_DIR, exist_ok=True)

# Ambang default (fallback otomatis jika MySQL dari branch etl belum aktif)
DEFAULT_THRESHOLDS = {
    f"BED-{i:02d}": {
        "crop_name": "Selada Hidroponik" if i <= 4 else "Pakcoy Hidroponik",
        "ph_min": 5.5,
        "ph_max": 6.5,
        "ec_min": 1.2,
        "ec_max": 2.4,
        "water_temp_min": 18.0,
        "water_temp_max": 26.0,
        "air_temp_min": 18.0,
        "air_temp_max": 30.0,
        "humidity_min": 50.0,
        "humidity_max": 80.0,
    }
    for i in range(1, 9)
}

# Cache ambang MySQL & state cooldown di driver
_threshold_cache = {
    "data": DEFAULT_THRESHOLDS,
    "last_refresh": 0.0,
    "mysql_warned": False,
    "mysql_loaded": False,
}
_last_recommendation_ts = {}  # key: (zone_id, action) -> epoch seconds
_kafka_producer = None


# ==========================================
# HELPER: KAFKA PRODUCER, LOGGING, MYSQL
# ==========================================
def get_producer():
    global _kafka_producer
    if _kafka_producer is None:
        while True:
            try:
                _kafka_producer = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                    acks="all",
                )
                break
            except NoBrokersAvailable:
                print(f"[SPARK] Menunggu Kafka producer ({KAFKA_BOOTSTRAP})...")
                time.sleep(3)
    return _kafka_producer


def append_jsonl(filename, record):
    path = os.path.join(LOG_DIR, filename)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, default=str) + "\n")


def get_zone_thresholds():
    """Membaca ambang per zona dari MySQL (refresh tiap 60 dtk), fallback ke default."""
    now = time.time()
    if now - _threshold_cache["last_refresh"] < 60:
        return _threshold_cache["data"]

    _threshold_cache["last_refresh"] = now
    try:
        conn = pymysql.connect(
            host=MYSQL_HOST,
            port=MYSQL_PORT,
            user=MYSQL_USER,
            password=MYSQL_PASSWORD,
            database=MYSQL_DATABASE,
            connect_timeout=2,
            cursorclass=pymysql.cursors.DictCursor,
        )
        with conn.cursor() as cur:
            # Kontrak tabel master MySQL (disepakati dengan branch etl)
            cur.execute(
                """
                SELECT z.zone_id, c.crop_name,
                       c.ph_min, c.ph_max, c.ec_min, c.ec_max,
                       c.water_temp_min, c.water_temp_max,
                       c.air_temp_min, c.air_temp_max,
                       c.humidity_min, c.humidity_max
                FROM master_zone z
                JOIN master_crop c ON z.crop_id = c.crop_id
                """
            )
            rows = cur.fetchall()
        conn.close()

        if rows:
            num_keys = (
                "ph_min",
                "ph_max",
                "ec_min",
                "ec_max",
                "water_temp_min",
                "water_temp_max",
                "air_temp_min",
                "air_temp_max",
                "humidity_min",
                "humidity_max",
            )
            loaded = {
                r["zone_id"]: {
                    **r,
                    **{k: float(r[k]) for k in num_keys if r.get(k) is not None},
                }
                for r in rows
            }
            _threshold_cache["data"] = {**DEFAULT_THRESHOLDS, **loaded}
            if not _threshold_cache["mysql_loaded"] or _threshold_cache["mysql_warned"]:
                print(f"[SPARK] Berhasil memuat {len(rows)} ambang zona dari MySQL.")
                _threshold_cache["mysql_loaded"] = True
                _threshold_cache["mysql_warned"] = False
            return _threshold_cache["data"]
    except Exception as e:
        if not _threshold_cache["mysql_warned"]:
            print(f"[SPARK] MySQL belum tersedia ({e}); memakai ambang default Topik 3A.")
            _threshold_cache["mysql_warned"] = True

    return _threshold_cache["data"]


# ==========================================
# HANDLER FOREACHBATCH
# ==========================================
def make_agg_writer(window_label, kafka_topic, log_filename):
    def process_agg_batch(batch_df, batch_id):
        rows = batch_df.collect()
        if not rows:
            return
        producer = get_producer()
        for r in rows:
            record = {
                "window_type": window_label,
                "zone_id": r["zone_id"],
                "window_start": r["window"]["start"].isoformat() + "Z",
                "window_end": r["window"]["end"].isoformat() + "Z",
                "avg_ph": round(r["avg_ph"], 2) if r["avg_ph"] is not None else None,
                "avg_ec_ms_cm": round(r["avg_ec"], 2) if r["avg_ec"] is not None else None,
                "avg_water_temp_c": round(r["avg_water_temp"], 2) if r["avg_water_temp"] is not None else None,
                "avg_air_temp_c": round(r["avg_air_temp"], 2) if r["avg_air_temp"] is not None else None,
                "avg_humidity_pct": round(r["avg_humidity"], 2) if r["avg_humidity"] is not None else None,
                "avg_light_lux": round(r["avg_light_lux"], 1) if r["avg_light_lux"] is not None else None,
                "total_dose_ml": round(r["total_dose_ml"], 1) if r["total_dose_ml"] is not None else 0.0,
                "ph_oor_minutes": round((r["ph_oor_samples"] or 0) / 60.0, 2),
                "ec_oor_minutes": round((r["ec_oor_samples"] or 0) / 60.0, 2),
                "sample_count": r["sample_count"],
            }
            producer.send(kafka_topic, key=r["zone_id"].encode("utf-8"), value=record)
            append_jsonl(log_filename, record)
        producer.flush()
        print(f"[AGG-{window_label}] Batch #{batch_id}: memperbarui {len(rows)} zona -> {kafka_topic}")

    return process_agg_batch


def process_alerts_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    thresholds = get_zone_thresholds()
    producer = get_producer()
    alert_count = 0

    for r in rows:
        zone_id = r["zone_id"]
        th = thresholds.get(zone_id, DEFAULT_THRESHOLDS["BED-01"])
        ts_str = r["last_ts"].isoformat() + "Z" if r["last_ts"] else datetime.now(timezone.utc).isoformat()

        checks = [
            ("ph", r["avg_ph"], th["ph_min"], th["ph_max"]),
            ("ec_ms_cm", r["avg_ec"], th["ec_min"], th["ec_max"]),
            ("water_temp_c", r["avg_water_temp"], th["water_temp_min"], th["water_temp_max"]),
            ("air_temp_c", r["avg_air_temp"], th["air_temp_min"], th["air_temp_max"]),
            ("humidity_pct", r["avg_humidity"], th["humidity_min"], th["humidity_max"]),
        ]

        for metric, val, low, high in checks:
            if val is None:
                continue
            if val < low or val > high:
                severity = "HIGH" if metric in ("ph", "ec_ms_cm") else "MEDIUM"
                alert = {
                    "alert_id": str(uuid.uuid4()),
                    "timestamp": ts_str,
                    "zone_id": zone_id,
                    "crop_name": th["crop_name"],
                    "metric": metric,
                    "value": round(val, 2),
                    "threshold_min": low,
                    "threshold_max": high,
                    "status": "BELOW_MIN" if val < low else "ABOVE_MAX",
                    "severity": severity,
                }
                producer.send(TOPIC_ALERTS, key=zone_id.encode("utf-8"), value=alert)
                append_jsonl("alerts.jsonl", alert)
                alert_count += 1

    if alert_count > 0:
        producer.flush()
        print(f"[ALERT] Batch #{batch_id}: {alert_count} alert keluar ambang dikirim ke {TOPIC_ALERTS}")


def process_signature_batch(batch_df, batch_id):
    """Tantangan Signature: Rekomendasi dosing berbasis rata-rata 10 menit + cooldown."""
    rows = batch_df.collect()
    if not rows:
        return

    # Ambil window 10 menit paling mutakhir per zone_id agar tidak dobel dari sliding window
    latest_by_zone = {}
    for r in rows:
        z = r["zone_id"]
        if z not in latest_by_zone or r["window"]["end"] > latest_by_zone[z]["window"]["end"]:
            latest_by_zone[z] = r

    thresholds = get_zone_thresholds()
    producer = get_producer()
    now_epoch = time.time()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    emitted = 0

    for zone_id, r in sorted(latest_by_zone.items()):
        if (r["nutrient_samples"] or 0) < 5:
            continue

        th = thresholds.get(zone_id, DEFAULT_THRESHOLDS["BED-01"])
        avg_ph = r["avg_ph"]
        avg_ec = r["avg_ec"]
        candidates = []

        # Aturan pH (10 menit)
        if avg_ph is not None:
            if avg_ph > th["ph_max"]:
                candidates.append(("PH_DOWN", "Rekomendasi dosis pH down", "ph", round(avg_ph, 2), th["ph_max"]))
            elif avg_ph < th["ph_min"]:
                candidates.append(("PH_UP", "Rekomendasi dosis pH up", "ph", round(avg_ph, 2), th["ph_min"]))

        # Aturan EC (10 menit)
        if avg_ec is not None:
            if avg_ec < th["ec_min"]:
                candidates.append(("ADD_NUTRIENT", "Rekomendasi tambah nutrisi", "ec_ms_cm", round(avg_ec, 2), th["ec_min"]))
            elif avg_ec > th["ec_max"]:
                candidates.append(("ADD_WATER", "Rekomendasi tambah air", "ec_ms_cm", round(avg_ec, 2), th["ec_max"]))

        for action, label, metric, trigger_val, threshold_val in candidates:
            cd_key = (zone_id, action)
            last_ts = _last_recommendation_ts.get(cd_key, 0.0)
            elapsed = now_epoch - last_ts

            if elapsed < COOLDOWN_SECONDS:
                remaining = int(COOLDOWN_SECONDS - elapsed)
                print(
                    f"[COOLDOWN] {zone_id} | {action} ditahan (avg {metric}={trigger_val}, "
                    f"sisa cooldown {remaining} dtk)"
                )
                continue

            _last_recommendation_ts[cd_key] = now_epoch
            rec_event = {
                "recommendation_id": str(uuid.uuid4()),
                "timestamp": now_iso,
                "zone_id": zone_id,
                "crop_name": th["crop_name"],
                "action": action,
                "recommendation": label,
                "trigger_metric": metric,
                "trigger_avg_10m": trigger_val,
                "threshold_limit": threshold_val,
                "window_start": r["window"]["start"].isoformat() + "Z",
                "window_end": r["window"]["end"].isoformat() + "Z",
                "sample_count": r["nutrient_samples"],
                "cooldown_seconds": COOLDOWN_SECONDS,
            }
            producer.send(TOPIC_RECS, key=zone_id.encode("utf-8"), value=rec_event)
            append_jsonl("recommendations.jsonl", rec_event)
            emitted += 1
            print(
                f"[REKOMENDASI] {zone_id} ({th['crop_name']}) -> {label} | "
                f"avg 10m {metric}={trigger_val} (batas {threshold_val}) | cooldown={COOLDOWN_SECONDS}s"
            )

    if emitted > 0:
        producer.flush()


# ==========================================
# MAIN SPARK STRUCTURED STREAMING
# ==========================================
def main():
    spark = (
        SparkSession.builder.appName("SmartGreenhouseStreaming")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"[SPARK] Memulai streaming dari {KAFKA_BOOTSTRAP} topik '{KAFKA_TOPIC_RAW}'...")

    data_schema = StructType(
        [
            StructField("ph", DoubleType(), True),
            StructField("ec_ms_cm", DoubleType(), True),
            StructField("water_temp_c", DoubleType(), True),
            StructField("air_temp_c", DoubleType(), True),
            StructField("humidity_pct", DoubleType(), True),
            StructField("light_lux", DoubleType(), True),
            StructField("pump_on", BooleanType(), True),
            StructField("dose_ml", DoubleType(), True),
        ]
    )

    payload_schema = StructType(
        [
            StructField("device_id", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("zone_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("data", data_schema, True),
        ]
    )

    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = raw_df.select(
        F.from_json(F.col("value").cast("string"), payload_schema).alias("p")
    ).select("p.*")

    # 1. Normalisasi timestamp (epoch integer vs ISO UTC vs ISO WIB +07:00) -> UTC Timestamp
    normalized_df = parsed_df.withColumn(
        "event_time",
        F.when(
            F.col("timestamp").rlike("^[0-9]+(\\.[0-9]+)?$"),
            F.to_timestamp(F.from_unixtime(F.col("timestamp").cast("double"))),
        ).otherwise(F.to_timestamp(F.col("timestamp"))),
    )

    # 2. Sanitasi ringan untuk stream: buang nilai mustahil & deduplikasi pesan ganda
    clean_df = (
        normalized_df.filter(
            F.col("device_id").isNotNull()
            & F.col("zone_id").isNotNull()
            & F.col("event_time").isNotNull()
        )
        .select(
            "device_id",
            "device_type",
            "zone_id",
            "event_time",
            F.when(F.col("data.ph").between(0.0, 14.0), F.col("data.ph")).alias("ph"),
            F.when(F.col("data.ec_ms_cm").between(0.0, 10.0), F.col("data.ec_ms_cm")).alias("ec_ms_cm"),
            F.when(F.col("data.water_temp_c").between(0.0, 50.0), F.col("data.water_temp_c")).alias("water_temp_c"),
            F.when(F.col("data.air_temp_c").between(-10.0, 60.0), F.col("data.air_temp_c")).alias("air_temp_c"),
            F.when(F.col("data.humidity_pct").between(0.0, 100.0), F.col("data.humidity_pct")).alias("humidity_pct"),
            F.when(F.col("data.light_lux").between(0.0, 200000.0), F.col("data.light_lux")).alias("light_lux"),
            F.when(F.col("data.dose_ml") >= 0.0, F.col("data.dose_ml")).alias("dose_ml"),
        )
        .withWatermark("event_time", "2 minutes")
        .dropDuplicates(["device_id", "event_time"])
    )

    def build_window_agg(df, window_duration):
        return df.groupBy(F.window("event_time", window_duration), F.col("zone_id")).agg(
            F.avg("ph").alias("avg_ph"),
            F.avg("ec_ms_cm").alias("avg_ec"),
            F.avg("water_temp_c").alias("avg_water_temp"),
            F.avg("air_temp_c").alias("avg_air_temp"),
            F.avg("humidity_pct").alias("avg_humidity"),
            F.avg("light_lux").alias("avg_light_lux"),
            F.sum("dose_ml").alias("total_dose_ml"),
            F.sum(F.when((F.col("ph") < 5.5) | (F.col("ph") > 6.5), 1).otherwise(0)).alias("ph_oor_samples"),
            F.sum(F.when((F.col("ec_ms_cm") < 1.2) | (F.col("ec_ms_cm") > 2.4), 1).otherwise(0)).alias("ec_oor_samples"),
            F.count("*").alias("sample_count"),
        )

    # Stream 1: Agregasi Window 5 Menit
    q_agg_5m = (
        build_window_agg(clean_df, "5 minutes")
        .writeStream.outputMode("update")
        .foreachBatch(make_agg_writer("5m", TOPIC_AGG_5M, "agg_5m.jsonl"))
        .option("checkpointLocation", "/tmp/spark-checkpoints/agg_5m")
        .trigger(processingTime="15 seconds")
        .start()
    )

    # Stream 2: Agregasi Window 30 Menit
    q_agg_30m = (
        build_window_agg(clean_df, "30 minutes")
        .writeStream.outputMode("update")
        .foreachBatch(make_agg_writer("30m", TOPIC_AGG_30M, "agg_30m.jsonl"))
        .option("checkpointLocation", "/tmp/spark-checkpoints/agg_30m")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # Stream 3: Alert Real-Time (ringkas per zona tiap 10 detik)
    alert_summary_df = clean_df.groupBy(F.window("event_time", "10 seconds"), F.col("zone_id")).agg(
        F.max("event_time").alias("last_ts"),
        F.avg("ph").alias("avg_ph"),
        F.avg("ec_ms_cm").alias("avg_ec"),
        F.avg("water_temp_c").alias("avg_water_temp"),
        F.avg("air_temp_c").alias("avg_air_temp"),
        F.avg("humidity_pct").alias("avg_humidity"),
    )
    q_alerts = (
        alert_summary_df.writeStream.outputMode("update")
        .foreachBatch(process_alerts_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/alerts")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # Stream 4: Tantangan Signature (Rata-rata 10 menit pH & EC + Cooldown)
    sig_df = (
        clean_df.filter(F.col("device_type") == "nutrient")
        .groupBy(F.window("event_time", "10 minutes", "1 minute"), F.col("zone_id"))
        .agg(
            F.avg("ph").alias("avg_ph"),
            F.avg("ec_ms_cm").alias("avg_ec"),
            F.count("ph").alias("nutrient_samples"),
        )
    )
    q_signature = (
        sig_df.writeStream.outputMode("update")
        .foreachBatch(process_signature_batch)
        .option("checkpointLocation", "/tmp/spark-checkpoints/signature")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()