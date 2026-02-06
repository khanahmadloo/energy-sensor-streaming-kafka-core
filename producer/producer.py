import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer

conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(conf)

topic = "energy-raw-events"

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

while True:
    event = {
        "meter_id": f"MTR-{random.randint(1000, 2000)}",
        "timestamp": datetime.utcnow().isoformat(),
        "energy_kwh": round(random.uniform(0.5, 10.0), 2),
        "location": "DK-VEJLE",
        "status": "OK"
    }

    producer.produce(
        topic=topic,
        value=json.dumps(event),
        callback=delivery_report
    )

    producer.flush()
    time.sleep(2)
