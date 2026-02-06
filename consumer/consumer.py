import json
from confluent_kafka import Consumer
from datetime import datetime

conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "energy-consumer-group",
    "auto.offset.reset": "earliest"
}

consumer = Consumer(conf)

topic = "energy-raw-events"
consumer.subscribe([topic])

print("Kafka Consumer started. Waiting for messages...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        event = json.loads(msg.value().decode("utf-8"))

        print(
            f"[{datetime.utcnow().isoformat()}] "
            f"Meter={event['meter_id']} | "
            f"Energy={event['energy_kwh']} kWh | "
            f"Location={event['location']} | "
            f"Status={event['status']}"
        )

except KeyboardInterrupt:
    print("Stopping consumer...")

finally:
    consumer.close()
