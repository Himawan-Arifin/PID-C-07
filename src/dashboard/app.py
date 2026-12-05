import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal

import mysql.connector
import psycopg2
from flask import Flask, jsonify, render_template, request
from kafka import KafkaConsumer
from psycopg2.extras import RealDictCursor


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [dashboard] %(message)s",
)
logger = logging.getLogger(__name__)
app = Flask(__name__)

PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "user": os.getenv("POSTGRES_USER", "dw_user"),
    "password": os.getenv("POSTGRES_PASSWORD", "changeme_dw"),
    "dbname": os.getenv("POSTGRES_DB", "greenhouse_dw"),
    "connect_timeout": 5,
}
MYSQL_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "mysql"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER", "pid_user"),
    "password": os.getenv("MYSQL_PASSWORD", "changeme_mysql"),
    "database": os.getenv("MYSQL_DATABASE", "greenhouse_master"),
    "connection_timeout": 5,
}
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPICS = [
    os.getenv("KAFKA_TOPIC_AGG_5M", "greenhouse.agg.5m"),
    os.getenv("KAFKA_TOPIC_AGG_30M", "greenhouse.agg.30m"),
    os.getenv("KAFKA_TOPIC_ALERTS", "greenhouse.alerts"),
    os.getenv("KAFKA_TOPIC_RECOMMENDATIONS", "greenhouse.recommendations"),
]


@contextmanager
def db_connection():
    connection = psycopg2.connect(**PG_CONFIG)
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def json_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def parse_timestamp(value):
    if not value:
        raise ValueError("Kafka event is missing its timestamp")
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def ensure_zone(cursor, zone_id):
    cursor.execute(
        """
        INSERT INTO dim_zone (zone_id, zone_name, crop_id, crop_name)
        VALUES (%s, %s, NULL, NULL)
        ON CONFLICT (zone_id) DO NOTHING
        """,
        (zone_id, zone_id),
    )


def ensure_time(cursor, event_time):
    event_time = event_time.astimezone(timezone.utc)
    cursor.execute(
        """
        INSERT INTO dim_time (time_id, date_only, hour_of_day, day_of_week)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (time_id) DO NOTHING
        """,
        (
            event_time,
            event_time.date(),
            event_time.hour,
            event_time.weekday(),
        ),
    )


def number(record, key):
    value = record.get(key)
    return None if value is None else float(value)


def store_aggregate(cursor, record, window_type):
    zone_id = record["zone_id"]
    window_start = parse_timestamp(record["window_start"])
    window_end = parse_timestamp(record["window_end"])
    ensure_zone(cursor, zone_id)
    ensure_time(cursor, window_start)
    cursor.execute(
        """
        INSERT INTO fact_zone_window (
            window_type, zone_id, time_id, window_end,
            avg_ph, avg_ec_ms_cm, avg_water_temp_c, avg_air_temp_c,
            avg_humidity_pct, avg_light_lux, total_dose_ml,
            ph_oor_minutes, ec_oor_minutes, sample_count
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (window_type, zone_id, time_id) DO UPDATE SET
            window_end = EXCLUDED.window_end,
            avg_ph = EXCLUDED.avg_ph,
            avg_ec_ms_cm = EXCLUDED.avg_ec_ms_cm,
            avg_water_temp_c = EXCLUDED.avg_water_temp_c,
            avg_air_temp_c = EXCLUDED.avg_air_temp_c,
            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
            avg_light_lux = EXCLUDED.avg_light_lux,
            total_dose_ml = EXCLUDED.total_dose_ml,
            ph_oor_minutes = EXCLUDED.ph_oor_minutes,
            ec_oor_minutes = EXCLUDED.ec_oor_minutes,
            sample_count = EXCLUDED.sample_count
        """,
        (
            window_type,
            zone_id,
            window_start,
            window_end,
            number(record, "avg_ph"),
            number(record, "avg_ec_ms_cm"),
            number(record, "avg_water_temp_c"),
            number(record, "avg_air_temp_c"),
            number(record, "avg_humidity_pct"),
            number(record, "avg_light_lux"),
            number(record, "total_dose_ml"),
            number(record, "ph_oor_minutes"),
            number(record, "ec_oor_minutes"),
            int(record.get("sample_count") or 0),
        ),
    )


def store_recommendation(cursor, record):
    event_time = parse_timestamp(record["timestamp"])
    zone_id = record["zone_id"]
    ensure_zone(cursor, zone_id)
    ensure_time(cursor, event_time)
    cursor.execute(
        """
        INSERT INTO fact_recommendation (
            recommendation_id, event_time, zone_id, crop_name, action,
            recommendation, trigger_metric, trigger_avg_10m, threshold_limit,
            window_start, window_end, sample_count, cooldown_seconds
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (recommendation_id) DO NOTHING
        """,
        (
            record["recommendation_id"],
            event_time,
            zone_id,
            record.get("crop_name"),
            record["action"],
            record.get("recommendation"),
            record.get("trigger_metric"),
            number(record, "trigger_avg_10m"),
            number(record, "threshold_limit"),
            parse_timestamp(record["window_start"]) if record.get("window_start") else None,
            parse_timestamp(record["window_end"]) if record.get("window_end") else None,
            record.get("sample_count"),
            record.get("cooldown_seconds"),
        ),
    )


def store_alert(cursor, record):
    event_time = parse_timestamp(record["timestamp"])
    zone_id = record["zone_id"]
    ensure_zone(cursor, zone_id)
    ensure_time(cursor, event_time)
    cursor.execute(
        """
        INSERT INTO fact_alert (
            alert_id, event_time, zone_id, crop_name, metric, value,
            threshold_min, threshold_max, status, severity
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (alert_id) DO NOTHING
        """,
        (
            record["alert_id"],
            event_time,
            zone_id,
            record.get("crop_name"),
            record["metric"],
            number(record, "value"),
            number(record, "threshold_min"),
            number(record, "threshold_max"),
            record.get("status"),
            record.get("severity"),
        ),
    )


def persist_kafka_message(topic, payload):
    with db_connection() as connection:
        with connection.cursor() as cursor:
            if topic == KAFKA_TOPICS[0]:
                store_aggregate(cursor, payload, "5m")
            elif topic == KAFKA_TOPICS[1]:
                store_aggregate(cursor, payload, "30m")
            elif topic == KAFKA_TOPICS[2]:
                store_alert(cursor, payload)
            elif topic == KAFKA_TOPICS[3]:
                store_recommendation(cursor, payload)


def kafka_sink():
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                *KAFKA_TOPICS,
                bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                group_id="greenhouse-dashboard-warehouse",
                value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            logger.info("Kafka sink subscribed to %s at %s", KAFKA_TOPICS, KAFKA_BOOTSTRAP)
            while True:
                batches = consumer.poll(timeout_ms=1000, max_records=200)
                for topic_partition, messages in batches.items():
                    for message in messages:
                        persist_kafka_message(message.topic, message.value)
                if batches:
                    consumer.commit()
        except Exception:
            logger.exception("Kafka-to-warehouse sink stopped unexpectedly; retrying in 5 seconds")
            if consumer is not None:
                consumer.close()
            time.sleep(5)


def start_kafka_sink():
    thread = threading.Thread(target=kafka_sink, name="kafka-warehouse-sink", daemon=True)
    thread.start()


def query_rows(sql, params=()):
    with db_connection() as connection:
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            cursor.execute(sql, params)
            return [
                {key: json_value(value) for key, value in row.items()}
                for row in cursor.fetchall()
            ]


def valid_zone(zone_id):
    return zone_id is None or (
        len(zone_id) == 6 and zone_id.startswith("BED-") and zone_id[4:].isdigit()
    )


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/health")
def health():
    with db_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
    return jsonify({"status": "ok"})


@app.get("/api/overview")
def overview():
    rows = query_rows(
        """
        WITH latest AS (
            SELECT DISTINCT ON (zone_id)
                zone_id, time_id, window_end, avg_ph, avg_ec_ms_cm,
                avg_water_temp_c, avg_air_temp_c, avg_humidity_pct,
                avg_light_lux, total_dose_ml, ph_oor_minutes, ec_oor_minutes,
                sample_count
            FROM fact_zone_window
            WHERE window_type = '5m'
            ORDER BY zone_id, time_id DESC
        )
        SELECT z.zone_id, z.zone_name, z.crop_name,
               latest.time_id AS updated_at, latest.avg_ph, latest.avg_ec_ms_cm,
               latest.avg_water_temp_c, latest.avg_air_temp_c,
               latest.avg_humidity_pct, latest.avg_light_lux,
               latest.total_dose_ml, latest.ph_oor_minutes,
               latest.ec_oor_minutes, latest.sample_count
        FROM dim_zone z
        LEFT JOIN latest ON latest.zone_id = z.zone_id
        ORDER BY z.zone_id
        """
    )
    return jsonify({"zones": rows})


@app.get("/api/history")
def history():
    zone_id = request.args.get("zone")
    days_text = request.args.get("days", "7")
    try:
        days = int(days_text)
    except ValueError:
        return jsonify({"error": "days harus berupa bilangan bulat 1–30"}), 400
    if days < 1 or days > 30 or not valid_zone(zone_id):
        return jsonify({"error": "Parameter days (1–30) atau zone tidak valid"}), 400

    sql = """
        SELECT f.zone_id, f.time_id, f.avg_ph, f.avg_ec_ms_cm,
               f.avg_water_temp_c, f.avg_air_temp_c, f.avg_humidity_pct,
               f.avg_light_lux, f.total_dose_ml, f.alert_count,
               f.sample_count
        FROM fact_zone_hourly f
        WHERE f.time_id >= NOW() - (%s * INTERVAL '1 day')
    """
    params = [days]
    if zone_id:
        sql += " AND f.zone_id = %s"
        params.append(zone_id)
    sql += " ORDER BY f.time_id"
    return jsonify({"rows": query_rows(sql, params)})


@app.get("/api/alerts")
def alerts():
    return jsonify(
        {
            "rows": query_rows(
                """
                SELECT alert_id, event_time, zone_id, crop_name, metric, value,
                       threshold_min, threshold_max, status, severity
                FROM fact_alert
                ORDER BY event_time DESC
                LIMIT 30
                """
            )
        }
    )


@app.get("/api/recommendations")
def recommendations():
    return jsonify(
        {
            "rows": query_rows(
                """
                SELECT recommendation_id, event_time, zone_id, crop_name, action,
                       recommendation, trigger_metric, trigger_avg_10m,
                       threshold_limit, cooldown_seconds
                FROM fact_recommendation
                ORDER BY event_time DESC
                LIMIT 30
                """
            )
        }
    )


@app.get("/api/dq/latest")
def latest_data_quality():
    connection = mysql.connector.connect(**MYSQL_CONFIG)
    try:
        with connection.cursor(dictionary=True) as cursor:
            cursor.execute(
                """
                SELECT source_batch, run_timestamp, total_raw_records,
                       total_clean_records, total_dirty_caught,
                       caught_out_of_range, caught_missing_null,
                       caught_inconsistent_timestamp, caught_duplicate
                FROM dq_audit_logs
                ORDER BY run_timestamp DESC
                LIMIT 1
                """
            )
            row = cursor.fetchone()
    finally:
        connection.close()

    if row:
        row = {key: json_value(value) for key, value in row.items()}
    return jsonify({"audit": row})


if __name__ == "__main__":
    start_kafka_sink()
    app.run(host="0.0.0.0", port=int(os.getenv("DASHBOARD_PORT", "3000")), threaded=True)
