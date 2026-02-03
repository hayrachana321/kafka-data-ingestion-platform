import json, os
from datetime import datetime
from kafka import KafkaConsumer

TOPIC = "train-status-events"
BASE = "out"
BRONZE = os.path.join(BASE, "bronze.jsonl")
SILVER = os.path.join(BASE, "silver.jsonl")
BAD = os.path.join(BASE, "bad.jsonl")

os.makedirs(BASE, exist_ok=True)

def write(path: str, obj: dict):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj) + "\n")

def validate(e: dict):
    required = ["event_id", "event_time", "train_id", "status"]
    missing = [r for r in required if not e.get(r)]
    return missing

def load_processed_from_files():
    processed = set()
    for path in (SILVER, BAD):
        if not os.path.exists(path):
            continue
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    eid = obj.get("event_id")
                    if eid:
                        processed.add(eid)
                except Exception:
                    # ignore bad lines
                    pass
    return processed

processed_ids = load_processed_from_files()
print(f"Startup: loaded processed_ids={len(processed_ids)} from silver/bad")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="validator-v1",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print("Consuming... (Ctrl+C to stop)")

try:
    for msg in consumer:
        e = msg.value
        e["_ingested_at"] = datetime.utcnow().isoformat() + "Z"

        # Bronze: raw (duplicates allowed)
        write(BRONZE, e)

        event_id = e.get("event_id")
        if not event_id:
            e["_error"] = "missing=['event_id']"
            write(BAD, e)
            print("❌ bad: missing event_id")
            continue

        if event_id in processed_ids:
            print(f"↩️ duplicate skipped (event_id={event_id})")
            continue

        missing = validate(e)
        if not missing:
            write(SILVER, e)
            print(f"✅ valid: train_id={e.get('train_id')} status={e.get('status')} event_id={event_id}")
        else:
            e["_error"] = f"missing={missing}"
            write(BAD, e)
            print(f"❌ bad: {e['_error']} event_id={event_id}")

        processed_ids.add(event_id)

except KeyboardInterrupt:
    print("\nStopped by user.")
