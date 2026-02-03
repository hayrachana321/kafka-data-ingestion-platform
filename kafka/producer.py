import json, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def make_event(train_id, status, delay):
    return {
        "event_id": str(uuid.uuid4()),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "train_id": train_id,
        "status": status,
        "location": "TORONTO",
        "delay_minutes": delay,
        "source_system": "OPS_SYS",
    }

events = [
    ("TR123", "DELAYED", 15),
    ("TR123", "IN_TRANSIT", None),
    ("TR777", "ARRIVED", 0),
]

for t, s, d in events:
    producer.send("train-status-events", key=t, value=make_event(t, s, d))

# intentionally bad event (missing train_id)
producer.send(
    "train-status-events",
    key="BAD",
    value={"event_id": "bad1", "status": "DELAYED"}
)

producer.flush()
print("✅ Events sent to Kafka")
