import argparse
import json
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaConsumer
from pymongo import MongoClient

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")

MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASSWORD = os.getenv("MONGO_PASSWORD", "changeme_mongo")
MONGO_DB = os.getenv("MONGO_DB", "greenhouse_raw")
MONGO_RAW_COLLECTION = os.getenv("MONGO_RAW_COLLECTION", "raw_telemetry")


def get_mongo_raw_collection():
    """Membuat koneksi ke koleksi raw MongoDB sesuai konfigurasi .env."""
    if MONGO_USER and MONGO_PASSWORD:
        uri = f"mongodb://{MONGO_USER}:{MONGO_PASSWORD}@{MONGO_HOST}:{MONGO_PORT}/?authSource=admin"
    else:
        uri = f"mongodb://{MONGO_HOST}:{MONGO_PORT}/"
    client = MongoClient(uri)
    db = client[MONGO_DB]
    return client, db[MONGO_RAW_COLLECTION]


def ingest_from_jsonl(filepath: str, batch_size: int = 2000):
    """Membaca file .jsonl (misalnya data/backfill_7days.jsonl) dan memasukkan payload mentah ke MongoDB."""
    client, col = get_mongo_raw_collection()
    buffer = []
    inserted_total = 0

    try:
        with open(filepath, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                raw_payload = json.loads(line)
                doc = {
                    "raw_payload": raw_payload,
                    "device_id": raw_payload.get("device_id"),
                    "device_type": raw_payload.get("device_type"),
                    "zone_id": raw_payload.get("zone_id"),
                    "raw_timestamp": raw_payload.get("timestamp"),
                    "source": "backfill_jsonl",
                    "ingested_at": datetime.now(timezone.utc).isoformat(),
                    "_is_processed": False,
                }
                buffer.append(doc)
                if len(buffer) >= batch_size:
                    col.insert_many(buffer)
                    inserted_total += len(buffer)
                    buffer.clear()

        if buffer:
            col.insert_many(buffer)
            inserted_total += len(buffer)

        print(f"[MONGO_SINK] Selesai memuat {inserted_total} dokumen mentah dari {filepath} ke {MONGO_DB}.{MONGO_RAW_COLLECTION}.")
    finally:
        client.close()


def consume_kafka_to_mongo(batch_size: int = 200, max_messages: int | None = None):
    """Mengonsumsi topik Kafka mentah dan menyimpan payload JSON mentah apa adanya ke MongoDB."""
    servers = [s.strip() for s in KAFKA_BOOTSTRAP_SERVERS.split(",") if s.strip()]
    consumer = KafkaConsumer(
        KAFKA_TOPIC_RAW,
        bootstrap_servers=servers,
        group_id=os.getenv("KAFKA_MONGO_GROUP_ID", "pid-c-07-mongo-raw-sink"),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    client, col = get_mongo_raw_collection()
    buffer = []
    consumed_total = 0

    print(f"[MONGO_SINK] Mendengarkan topik '{KAFKA_TOPIC_RAW}' di {servers}...")
    try:
        for msg in consumer:
            raw_payload = msg.value
            doc = {
                "raw_payload": raw_payload,
                "device_id": raw_payload.get("device_id") if isinstance(raw_payload, dict) else None,
                "device_type": raw_payload.get("device_type") if isinstance(raw_payload, dict) else None,
                "zone_id": raw_payload.get("zone_id") if isinstance(raw_payload, dict) else None,
                "raw_timestamp": raw_payload.get("timestamp") if isinstance(raw_payload, dict) else None,
                "kafka_topic": msg.topic,
                "kafka_partition": msg.partition,
                "kafka_offset": msg.offset,
                "source": "kafka_stream",
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                "_is_processed": False,
            }
            buffer.append(doc)
            consumed_total += 1

            if len(buffer) >= batch_size:
                col.insert_many(buffer)
                buffer.clear()
                print(f"[MONGO_SINK] Tersimpan {consumed_total} pesan ke {MONGO_DB}.{MONGO_RAW_COLLECTION}.")

            if max_messages is not None and consumed_total >= max_messages:
                break
    except KeyboardInterrupt:
        print("\n[MONGO_SINK] Dihentikan oleh pengguna.")
    finally:
        if buffer:
            col.insert_many(buffer)
            print(f"[MONGO_SINK] Flush akhir {len(buffer)} pesan (total {consumed_total}).")
        consumer.close()
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Kafka-to-MongoDB Raw Telemetry Sink")
    parser.add_argument("--jsonl-file", default=None, help="Path file .jsonl untuk mode backfill ke MongoDB")
    parser.add_argument("--batch-size", type=int, default=200, help="Ukuran batch insert ke MongoDB")
    parser.add_argument("--max-messages", type=int, default=None, help="Batas jumlah pesan Kafka (opsional)")
    args = parser.parse_args()

    if args.jsonl_file:
        ingest_from_jsonl(args.jsonl_file, batch_size=args.batch_size)
    else:
        consume_kafka_to_mongo(batch_size=args.batch_size, max_messages=args.max_messages)