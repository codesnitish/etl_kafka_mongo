# test.py
import json
from confluent_kafka import Consumer, KafkaError

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "ad.raw.events"

# Konfigurasi consumer - hanya ambil event baru setelah consumer start
conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "ad-log-test-consumer",        # bisa diganti tiap run kalau mau fresh
    "auto.offset.reset": "latest",             # Hanya event baru (penting!)
    "enable.auto.commit": True,                # Auto commit offset
    "session.timeout.ms": 10000,
    "heartbeat.interval.ms": 3000,
}

consumer = Consumer(conf)
consumer.subscribe([TOPIC])

print("🚀 Kafka Consumer started - listening to topic:", TOPIC)
print("   Menarik data setiap ~5 detik, hanya print jika ada event baru...\n")

try:
    while True:
        msg = consumer.poll(timeout=5.0)  # Poll maksimal 5 detik

        if msg is None:
            # Timeout = tidak ada pesan baru → tidak print apa-apa
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print("Consumer error:", msg.error())
                continue

        # Ada pesan baru!
        value = msg.value().decode("utf-8")
        event = json.loads(value)

        print(f"📥 NEW EVENT → event_id={event.get('event_id')}  user={event.get('user')}  time={event.get('timestamp', 'N/A')}")
        print(json.dumps(event, indent=4))
        print("-" * 80)

except KeyboardInterrupt:
    print("\n🛑 Consumer dihentikan oleh user")
finally:
    consumer.close()
    print("Consumer ditutup dengan aman.")