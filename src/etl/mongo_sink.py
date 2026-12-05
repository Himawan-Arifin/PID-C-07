import argparse
import json
import os
import time
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaConsumer
from pymongo import MongoClient

load_dotenv()

# Konfigurasi dari .env
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")

MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASSWORD = os.getenv("MONGO_PASSWORD", "changeme_mongo")
MONGO_DB = os.getenv("MONGO_DB", "greenhouse_raw")


def get_mongo_collection():
    uri = f"mongodb://{MONGO_USER}:{MONGO_PASSWORD}@{MONGO_HOST}:{MONGO_PORT}/?authSource=admin"
    client = MongoClient(uri)
    db = client[MONGO_DB]
    collection = db["raw_telemetry"]
    # Buat index pada _is_processed agar query batch Airflow cepat
    collection.create_index("_is_processed")
    return collection


def enrich_raw_document(payload: dict, source_mode: str) -> dict:
    """Menambahkan metadata internal tanpa mengubah isi pesan asli (termasuk data kotor)."""
    doc = dict(payload)
    doc["_ingested_at"] = datetime.now(timezone.utc).isoformat()
    doc["_is_processed"] = False
    doc["_source_mode"] = source_mode
    return doc


def run_kafka_sink():
    collection = get_mongo_collection()
    print(f"[MONGO-SINK] Menghubungkan ke Kafka {KAFKA_BOOTSTRAP_SERVERS} (topik: {KAFKA_TOPIC_RAW})...")

    consumer = KafkaConsumer(
        KAFKA_TOPIC_RAW,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="mongo-raw-sink-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    batch = []
    batch_size = 100
    last_flush = time.time()
    total_inserted = 0

    print("[MONGO-SINK] Berhasil terhubung! Menunggu pesan masuk...")
    try:
        for message in consumer:
            raw_doc = enrich_raw_document(message.value, source_mode="kafka_stream")
            batch.append(raw_doc)

            if len(batch) >= batch_size or (time.time() - last_flush) >= 2.0:
                collection.insert_many(batch)
                total_inserted += len(batch)
                print(f"[MONGO-SINK] Tersimpan: {total_inserted} pesan mentah ke MongoDB.")
                batch.clear()
                last_flush = time.time()

    except KeyboardInterrupt:
        if batch:
            collection.insert_many(batch)
            total_inserted += len(batch)
        print(f"\n[MONGO-SINK] Dihentikan. Total tersimpan: {total_inserted} dokumen.")
    finally:
        consumer.close()


def run_backfill_ingest(filepath: str):
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"File backfill tidak ditemukan: {filepath}")

    collection = get_mongo_collection()
    print(f"[MONGO-BACKFILL] Membaca file {filepath}...")

    batch = []
    batch_size = 5000
    total_inserted = 0

    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            payload = json.loads(line)
            batch.append(enrich_raw_document(payload, source_mode="backfill_7days"))

            if len(batch) >= batch_size:
                collection.insert_many(batch)
                total_inserted += len(batch)
                print(f"[MONGO-BACKFILL] Progress: {total_inserted} dokumen masuk...")
                batch.clear()

    if batch:
        collection.insert_many(batch)
        total_inserted += len(batch)

    print(f"[MONGO-BACKFILL] Selesai! Total {total_inserted} dokumen historis masuk ke '{MONGO_DB}.raw_telemetry'.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka to MongoDB Raw Storage Sink")
    parser.add_argument(
        "--backfill-file",
        default=None,
        help="Path ke file .jsonl hasil simulator --mode backfill untuk ingest langsung ke MongoDB",
    )
    args = parser.parse_args()

    if args.backfill_file:
        run_backfill_ingest(args.backfill_file)
    else:
        run_kafka_sink()    