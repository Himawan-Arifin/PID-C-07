import argparse
import copy
import json
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone

# ==========================================
# KONFIGURASI DEFAULT (Bisa di-override via .env / CLI)
# ==========================================
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
INTERVAL_SEC = float(os.getenv("INTERVAL_SEC", "1.0"))   # ~1 pesan/detik/perangkat
DIRTY_RATE = float(os.getenv("DIRTY_RATE", "0.05"))      # 5% peluang data kotor

WIB = timezone(timedelta(hours=7))

# ==========================================
# DAFTAR 20 PERANGKAT (TOPIK 3 VARIAN A)
# ==========================================
NUTRIENT_DEVICES = [
    {"device_id": f"BED-{i:02d}-NUT", "device_type": "nutrient", "zone_id": f"BED-{i:02d}"}
    for i in range(1, 9)
]
CLIMATE_DEVICES = [
    {"device_id": f"BED-{i:02d}-CLM", "device_type": "climate", "zone_id": f"BED-{i:02d}"}
    for i in range(1, 9)
]
# Catatan: Ubah zone_id ke TANK-01..04 jika dim_zone di MySQL memisahkan tangki & bed
PUMP_DEVICES = [
    {"device_id": f"PUMP-{i:02d}", "device_type": "pump", "zone_id": f"BED-{i:02d}"}
    for i in range(1, 5)
]
ALL_DEVICES = NUTRIENT_DEVICES + CLIMATE_DEVICES + PUMP_DEVICES

# Profil target per bed agar 4 aturan signature (pH up/down, nutrisi/air) pasti terpicu
ZONE_PROFILES = {
    "BED-01": {"ph_target": 6.75, "ec_target": 1.80},  # Cenderung pH tinggi -> pH down
    "BED-02": {"ph_target": 6.00, "ec_target": 1.05},  # Cenderung EC rendah -> tambah nutrisi
    "BED-03": {"ph_target": 5.25, "ec_target": 1.90},  # Cenderung pH rendah -> pH up
    "BED-04": {"ph_target": 6.10, "ec_target": 2.65},  # Cenderung EC tinggi -> tambah air
    "BED-05": {"ph_target": 6.00, "ec_target": 1.75},  # Normal
    "BED-06": {"ph_target": 6.10, "ec_target": 1.85},  # Normal
    "BED-07": {"ph_target": 5.95, "ec_target": 1.65},  # Normal
    "BED-08": {"ph_target": 6.05, "ec_target": 1.95},  # Normal
}


def init_device_state():
    state = {}
    for d in NUTRIENT_DEVICES:
        prof = ZONE_PROFILES[d["zone_id"]]
        state[d["device_id"]] = {
            "ph": prof["ph_target"] + random.uniform(-0.1, 0.1),
            "ec_ms_cm": prof["ec_target"] + random.uniform(-0.08, 0.08),
            "water_temp_c": random.uniform(21.0, 23.0),
        }
    for d in CLIMATE_DEVICES:
        state[d["device_id"]] = {
            "air_temp_c": random.uniform(23.0, 26.0),
            "humidity_pct": random.uniform(62.0, 72.0),
        }
    return state


def create_empty_stats(mode, dirty_rate):
    return {
        "mode": mode,
        "dirty_rate_configured": dirty_rate,
        "total_events_generated": 0,
        "total_messages_sent": 0,
        "dirty_total": 0,
        "dirty_breakdown": {
            "out_of_range": 0,
            "missing_null": 0,
            "inconsistent_timestamp": 0,
            "duplicate": 0,
        },
    }


def save_json(filepath, data):
    folder = os.path.dirname(filepath)
    if folder:
        os.makedirs(folder, exist_ok=True)
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def generate_clean_data(device, ts_utc, device_state, tick_idx):
    dev_id = device["device_id"]
    dev_type = device["device_type"]
    zone_id = device["zone_id"]

    # Kurva siang-malam berdasarkan jam lokal WIB (0 di malam hari, puncak 1.0 jam 12:00)
    local_dt = ts_utc.astimezone(WIB)
    hour_wib = local_dt.hour + local_dt.minute / 60.0
    daylight = max(0.0, math.sin((hour_wib - 6.0) * math.pi / 12.0))

    if dev_type == "nutrient":
        st = device_state[dev_id]
        prof = ZONE_PROFILES[zone_id]

        # Osilasi lambat agar bed bermasalah keluar-masuk zona ambang secara alami
        wave = math.cos(tick_idx / 300.0)
        ph_goal = prof["ph_target"] - (0.15 * (1 - wave)) if prof["ph_target"] > 6.5 else (
            prof["ph_target"] + (0.15 * (1 - wave)) if prof["ph_target"] < 5.5 else prof["ph_target"]
        )
        ec_goal = prof["ec_target"] + (0.15 * (1 - wave)) if prof["ec_target"] < 1.2 else (
            prof["ec_target"] - (0.15 * (1 - wave)) if prof["ec_target"] > 2.4 else prof["ec_target"]
        )

        st["ph"] = round(max(4.5, min(7.5, st["ph"] + (ph_goal - st["ph"]) * 0.08 + random.uniform(-0.04, 0.04))), 2)
        st["ec_ms_cm"] = round(max(0.6, min(3.2, st["ec_ms_cm"] + (ec_goal - st["ec_ms_cm"]) * 0.08 + random.uniform(-0.03, 0.03))), 2)

        target_wtemp = 20.0 + (4.5 * daylight)
        st["water_temp_c"] = round(
            max(16.0, min(28.0, st["water_temp_c"] + (target_wtemp - st["water_temp_c"]) * 0.05 + random.uniform(-0.08, 0.08))),
            2,
        )
        return dict(st)

    if dev_type == "climate":
        st = device_state[dev_id]
        # Suhu naik di siang hari (~20.5 -> ~29.5 C); kelembaban turun (~78% -> ~54%)
        target_temp = 20.5 + (9.0 * daylight)
        target_hum = 78.0 - (24.0 * daylight)

        st["air_temp_c"] = round(
            max(16.0, min(33.0, st["air_temp_c"] + (target_temp - st["air_temp_c"]) * 0.08 + random.uniform(-0.2, 0.2))),
            2,
        )
        st["humidity_pct"] = round(
            max(42.0, min(88.0, st["humidity_pct"] + (target_hum - st["humidity_pct"]) * 0.08 + random.uniform(-0.4, 0.4))),
            2,
        )
        light_lux = (
            round(daylight * 45000 + random.uniform(0, 500), 1)
            if daylight > 0
            else round(random.uniform(0, 15), 1)
        )
        return {
            "air_temp_c": st["air_temp_c"],
            "humidity_pct": st["humidity_pct"],
            "light_lux": light_lux,
        }

    # Pompa dosing/sirkulasi: lebih sering aktif bila bed terkait sedang di luar rentang
    nut_state = device_state.get(f"{zone_id}-NUT", {})
    is_out_of_range = (
        nut_state.get("ph", 6.0) < 5.5
        or nut_state.get("ph", 6.0) > 6.5
        or nut_state.get("ec_ms_cm", 1.8) < 1.2
        or nut_state.get("ec_ms_cm", 1.8) > 2.4
    )
    pump_on = random.random() < (0.35 if is_out_of_range else 0.08)
    dose_ml = round(random.uniform(5.0, 25.0), 1) if pump_on else 0.0
    return {"pump_on": pump_on, "dose_ml": dose_ml}


def inject_dirty_data(payload, ts_utc, dirty_rate, stats):
    """Mengembalikan list payload (1 normal/kotor, atau 2 jika duplikat)."""
    stats["total_events_generated"] += 1
    if random.random() >= dirty_rate:
        return [payload]

    dirty_type = random.choice(["out_of_range", "missing_null", "inconsistent_timestamp", "duplicate"])
    stats["dirty_total"] += 1
    stats["dirty_breakdown"][dirty_type] += 1

    if dirty_type == "out_of_range":
        if payload["device_type"] == "nutrient":
            payload["data"]["ph"] = random.choice([15.0, -2.5])
        elif payload["device_type"] == "climate":
            payload["data"]["humidity_pct"] = 120.0
        else:
            payload["data"]["dose_ml"] = -50.0
        return [payload]

    if dirty_type == "missing_null":
        key = random.choice(list(payload["data"].keys()))
        payload["data"][key] = None
        return [payload]

    if dirty_type == "inconsistent_timestamp":
        if random.random() < 0.5:
            payload["timestamp"] = int(ts_utc.timestamp())  # Unix epoch
        else:
            payload["timestamp"] = ts_utc.astimezone(WIB).isoformat(timespec="seconds")  # WIB +07:00
        return [payload]

    # Duplicate message (1 pesan asli + 1 duplikat identik)
    return [payload, copy.deepcopy(payload)]


def run_stream(args):
    device_state = init_device_state()
    stats = create_empty_stats("stream", args.dirty_rate)
    client = None

    if not args.dry_run:
        import paho.mqtt.client as mqtt

        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="greenhouse-simulator")
        client.connect(args.broker, args.port, keepalive=60)
        client.loop_start()
        print(f"[STREAM] Terhubung ke MQTT Broker {args.broker}:{args.port}")
    else:
        print("[STREAM] Berjalan dalam mode DRY_RUN (tidak mengirim ke MQTT)")

    tick = 0
    try:
        while True:
            loop_start = time.time()
            now_utc = datetime.now(timezone.utc)

            for device in ALL_DEVICES:
                base_payload = {
                    "device_id": device["device_id"],
                    "device_type": device["device_type"],
                    "zone_id": device["zone_id"],
                    "timestamp": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "data": generate_clean_data(device, now_utc, device_state, tick),
                }
                messages = inject_dirty_data(base_payload, now_utc, args.dirty_rate, stats)
                topic = f"greenhouse/{device['zone_id']}/{device['device_type']}"

                for msg in messages:
                    if client:
                        client.publish(topic, json.dumps(msg), qos=1)
                    stats["total_messages_sent"] += 1

            tick += 1
            if tick % 5 == 0:
                save_json(args.log_file, stats)
                print(
                    f"[Tick {tick}] Terkirim: {stats['total_messages_sent']} | "
                    f"Kotor: {stats['dirty_total']} {stats['dirty_breakdown']}"
                )

            elapsed = time.time() - loop_start
            time.sleep(max(0.0, args.interval - elapsed))

    except KeyboardInterrupt:
        save_json(args.log_file, stats)
        print(f"\n[STREAM] Dihentikan. Statistik tersimpan di: {args.log_file}")
        if client:
            client.loop_stop()
            client.disconnect()


def run_backfill(args):
    device_state = init_device_state()
    stats = create_empty_stats("backfill", args.dirty_rate)

    out_dir = os.path.dirname(args.output)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    end_utc = datetime.now(timezone.utc).replace(microsecond=0)
    start_utc = end_utc - timedelta(days=args.days)
    step = timedelta(seconds=args.step_seconds)

    print(
        f"[BACKFILL] Membuat data {args.days} hari ({start_utc.isoformat()} s.d. {end_utc.isoformat()}) "
        f"dengan interval {args.step_seconds} detik..."
    )

    current_ts = start_utc
    tick = 0
    with open(args.output, "w", encoding="utf-8") as f_out:
        while current_ts <= end_utc:
            for device in ALL_DEVICES:
                base_payload = {
                    "device_id": device["device_id"],
                    "device_type": device["device_type"],
                    "zone_id": device["zone_id"],
                    "timestamp": current_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "data": generate_clean_data(device, current_ts, device_state, tick),
                }
                messages = inject_dirty_data(base_payload, current_ts, args.dirty_rate, stats)
                for msg in messages:
                    f_out.write(json.dumps(msg) + "\n")
                    stats["total_messages_sent"] += 1

            current_ts += step
            tick += 1

    save_json(args.log_file, stats)
    print(f"[BACKFILL] Selesai! Total baris: {stats['total_messages_sent']} -> {args.output}")
    print(f"[BACKFILL] Ringkasan data kotor tersimpan di: {args.log_file}")
    print(f"[BACKFILL] Detail kotor: {stats['dirty_breakdown']}")


def parse_args():
    parser = argparse.ArgumentParser(description="Simulator Smart Greenhouse Hidroponik (Topik 3 Varian A)")
    parser.add_argument("--mode", choices=["stream", "backfill"], default="stream")
    parser.add_argument("--broker", default=MQTT_BROKER)
    parser.add_argument("--port", type=int, default=MQTT_PORT)
    parser.add_argument("--interval", type=float, default=INTERVAL_SEC)
    parser.add_argument("--dirty-rate", type=float, default=DIRTY_RATE)
    parser.add_argument("--dry-run", action="store_true", help="Tes stream tanpa koneksi MQTT")
    parser.add_argument("--days", type=int, default=7, help="Jumlah hari untuk mode backfill")
    parser.add_argument(
        "--step-seconds",
        type=int,
        default=60,
        help="Interval antar data pada backfill (60 dtk = ~201rb baris untuk 7 hari)",
    )
    parser.add_argument("--output", default="data/backfill_7days.jsonl", help="File output backfill")
    parser.add_argument("--log-file", default="logs/dirty_injected.json", help="File log statistik data kotor")
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    if arguments.mode == "backfill":
        if arguments.log_file == "logs/dirty_injected.json":
            arguments.log_file = "logs/dirty_backfill.json"
        run_backfill(arguments)
    else:
        run_stream(arguments)