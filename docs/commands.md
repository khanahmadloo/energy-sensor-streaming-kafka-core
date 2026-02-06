# **Energy Sensor Streaming Platform – Kafka Core** – Executed Commands

This document contains all Kafka and Docker commands used during the setup
and execution of **Project 01 – Kafka Core Fundamentals**.

---

## 1. Start Kafka Environment

Start Kafka and Zookeeper using Docker Compose:

```bash
docker-compose up -d
```

Verify running containers:

```
docker ps
```

## 2. Create Kafka Topic

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic energy-raw-events --partitions 3 --replication-factor 1
```

## 3. Describe Kafka Topic

```
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic energy-raw
```

## 4. List Kafka Topics

```
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

## 5. Produce Messages (Python Producer)

```
python producer/producer.py
```

## 6. Consume Messages (Kafka Console Consumer)

```
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic energy-raw-even
```

## 7. Verify Kafka Broker Connectivity

```
docker exec -it kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

## 8. Stop Kafka Environment

```
docker-compose down
docker-compose down -v
```

## 9. Troubleshooting Commands

```
docker logs kafka
docker logs zookeeper
docker restart kafka
docker-compose restart
```

## 10. Environment Notes

```
- Host OS: Windows
- Container runtime: Docker Desktop (Linux containers)
- Shell: PowerShell
- Kafka and Zookeeper run in Docker
- Single-broker Kafka setup for local development
```