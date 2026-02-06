# Python Kafka Producer – Example Implementation

This document contains the Python producer code used in **Project 01 – Kafka Core**.
The producer simulates real-time energy sensor events and publishes them to Kafka.

---

## Producer Overview

- Language: Python
- Kafka Client: confluent-kafka
- Topic: `energy-raw-events`
- Message format: JSON
- Event frequency: one message every 2 seconds

---

## Producer Code

```python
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

```

------

## How to Run the Producer

Install dependencies:

```
pip install confluent-kafka
```

Run the producer:

```
python producer/producer.py
```

------

## Expected Output

- JSON messages published to Kafka
- Successful delivery confirmations
- Messages visible via Kafka console consumer

## Notes

- This producer is intentionally simple and designed for learning and demonstration.
- The implementation can be extended with keys, headers, schemas, or retries.

```

```