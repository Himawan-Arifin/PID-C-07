import json
import os
import time
import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

MQTT_BROKER = os.getenv("MQTT_BROKER", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "greenhouse/#")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "greenhouse.telemetry.raw")

forwarded_count = 0


def create_kafka_producer():
    """Retry otomatis karena Kafka KRaft butuh beberapa detik saat booting."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
                acks="all",
                retries=3,
            )
            print(f"[BRIDGE] Terhubung ke Kafka: {KAFKA_BOOTSTRAP}")
            return producer
        except NoBrokersAvailable:
            print(f"[BRIDGE] Menunggu Kafka ({KAFKA_BOOTSTRAP}) siap...")
            time.sleep(3)


producer = create_kafka_producer()


def on_connect(client, userdata, flags, reason_code, properties=None):
    print(f"[BRIDGE] Terhubung ke MQTT {MQTT_BROKER}:{MQTT_PORT} (rc={reason_code})")
    client.subscribe(MQTT_TOPIC, qos=1)
    print(f"[BRIDGE] Subscribe ke topik MQTT: {MQTT_TOPIC}")


def on_message(client, userdata, msg):
    global forwarded_count
    raw_bytes = msg.payload

    # Ambil device_id sebagai Kafka key agar urutan pesan per perangkat terjaga,
    # tetapi payload mentah (termasuk data kotor) diteruskan tanpa modifikasi.
    msg_key = None
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(parsed, dict) and parsed.get("device_id"):
            msg_key = str(parsed["device_id"]).encode("utf-8")
    except Exception:
        pass

    producer.send(KAFKA_TOPIC_RAW, key=msg_key, value=raw_bytes)
    forwarded_count += 1

    if forwarded_count % 100 == 0:
        producer.flush()
        print(f"[BRIDGE] Total diteruskan ke '{KAFKA_TOPIC_RAW}': {forwarded_count} pesan")


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="mqtt-kafka-bridge")
    client.on_connect = on_connect
    client.on_message = on_message

    while True:
        try:
            client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
            break
        except Exception as e:
            print(f"[BRIDGE] Menunggu MQTT ({MQTT_BROKER}:{MQTT_PORT}) siap: {e}")
            time.sleep(2)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\n[BRIDGE] Dihentikan.")
    finally:
        producer.flush()
        producer.close()
        client.disconnect()


if __name__ == "__main__":
    main()