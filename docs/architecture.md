# Project Architecture –  **Energy Sensor Streaming Platform – Kafka Core** 

This document describes the high-level architecture of **Kafka Core Fundamentals**.
The project demonstrates an end-to-end Kafka-based streaming pipeline using
Python producers and consumers.

## High-Level Architecture Overview

The system simulates real-time energy meter events that are produced,
streamed through Apache Kafka, and consumed by downstream applications.

## Architecture Diagram (Improved & Professional)

```
+--------------------------------------------------+
|                Python Producer                   |
|--------------------------------------------------|
| - Generates synthetic energy meter events        |
| - JSON messages                                  |
| - Uses kafka-python                              |
| - Keyed by meter_id                              |
+------------------------+-------------------------+
                         |
                         | Produce (TCP / Kafka Protocol)
                         v
+--------------------------------------------------+
|                Apache Kafka Broker               |
|--------------------------------------------------|
| Topic: energy-raw-events                         |
| - Partitions: 3                                  |
| - Replication Factor: 1                          |
|                                                  |
| [ Partition 0 | Partition 1 | Partition 2 ]      |
+------------------------+-------------------------+
                         |
                         | Consume (Consumer Group)
                         v
+--------------------------------------------------+
|                Python Consumer                   |
|--------------------------------------------------|
| - Reads events in real time                      |
| - Deserializes JSON                              |
| - Prints / processes messages                    |
| - Offset managed by Kafka                        |
+--------------------------------------------------+
```

## Architecture Components

### 1. Python Producer

- Generates real-time energy meter events
- Serializes events as JSON
- Publishes messages to Kafka
- Acts as the data ingestion layer

**Key responsibilities:**
- Event creation
- JSON serialization
- Kafka message delivery confirmation

---

### 2. Apache Kafka

Kafka acts as the central event streaming platform.

**Kafka responsibilities:**
- Durable storage of streaming events
- Partitioned log for scalability
- Offset management
- Decoupling producers and consumers

**Topic configuration:**
- Topic name: `energy-raw-events`
- Partitions: 3
- Replication factor: 1 (local development)

---

### 3. Python Consumer

- Subscribes to Kafka topics using a consumer group
- Polls messages in real time
- Deserializes JSON events
- Processes and validates incoming data

**Key responsibilities:**
- Message consumption
- Offset handling
- Basic real-time processing logic

---

## Data Flow Description

1. Python Producer generates an energy event
2. Event is published to the Kafka topic
3. Kafka stores the event in the appropriate partition
4. Python Consumer polls and processes the event
5. Consumer offsets are committed automatically

---

## Deployment Architecture

The Kafka environment runs locally using Docker Compose:

- Kafka Broker container
- Zookeeper container
- Python applications run on the host machine

This setup simulates a production-like environment while remaining lightweight
for local development and testing.

---

## Design Considerations

- Loose coupling between producer and consumer
- Scalable architecture using Kafka partitions
- Replayable event streams using offset control
- Simple, extensible design for future stream processing

---

## Future Extensions

This architecture is designed to be extended with:

- ksqlDB for SQL-based stream processing
- Kafka Connect for external system integration
- Apache Flink for advanced stream processing
- Schema Registry for schema enforcement
- Multiple consumer groups for parallel processing

---

## Summary

This project demonstrates a foundational Kafka streaming architecture
that reflects real-world event-driven system design principles.
It serves as a base for more advanced stream processing and data engineering projects.