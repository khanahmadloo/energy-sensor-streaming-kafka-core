# Python Kafka Consumer – Example Implementation

This document describes the Python-based Kafka consumer implemented in
**Project 01 – Kafka Core Fundamentals**.
The consumer reads real-time energy events from Kafka and processes them
as part of a consumer group.

---

## Consumer Overview

- Language: Python
- Kafka Client: confluent-kafka
- Topic: `energy-raw-events`
- Consumer Group: `energy-consumer-group`
- Offset strategy: earliest
- Message format: JSON

---

## Consumer Responsibilities

The consumer is responsible for:
- Subscribing to Kafka topics
- Polling messages in real time
- Deserializing JSON events
- Printing processed events for validation
- Graceful shutdown and offset handling

---

## Consumer Architecture

[Kafka Topic: energy-raw-events]
↓
[Python Consumer]
↓
[Real-time Event Processing]



---

## Consumer Code

```python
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

```

------

## How to Run the Consumer

Install dependencies (if not already installed):

```
pip install confluent-kafka
```

Run the consumer:

```
python consumer/consumer.py
```

## Expected Output

- Real-time JSON events printed to the console
- Continuous consumption of Kafka messages
- Consumer offsets managed automatically by Kafka

Example output:

```
Kafka Consumer started. Waiting for messages...
[2026-02-04T11:32:10] Meter=MTR-1456 | Energy=6.42 kWh | Location=DK-VEJLE | Status=OK
```

------

## Notes

- This consumer uses a Kafka consumer group for scalability.
- Offset reset policy is set to `earliest` for replayability.
- The implementation is intentionally simple and can be extended
   with persistence, transformations, or alerting logic.

```

```