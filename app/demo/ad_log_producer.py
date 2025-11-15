import json
import time
from confluent_kafka import Producer


KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "ad.raw.events"
LOG_FILE = "ad_logs.json"   # adjust if placed somewhere else


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✔ Sent to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")


def load_logs():
    with open(LOG_FILE, "r") as f:
        data = json.load(f)

    if isinstance(data, dict):
        # In case user mistakenly wrapped everything inside a dict
        data = data.get("records", [])

    return data


def start_emitter():
    print("🚀 Starting Active Directory Log Emitter Demo")
    print("Sending events every 10 seconds to Kafka topic:", TOPIC)

    logs = load_logs()

    p = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    for event in logs:
        payload = json.dumps(event)

        print(f"\n📤 Emitting event_id={event.get('event_id')} user={event.get('user')}")

        p.produce(
            topic=TOPIC,
            value=payload,
            callback=delivery_report
        )

        p.flush()
        time.sleep(10)

    print("\n🎉 All events emitted successfully!")


if __name__ == "__main__":
    start_emitter()
