# Kafka Data Ingestion Platform

## Overview
This project demonstrates an enterprise-style event-driven data ingestion platform using Kafka and Python.
It focuses on **reliability, replayability, data validation, and idempotent processing** rather than data volume.

## Architecture
Producer → Kafka Topic → Consumer Group  
                     ↓  
               Bronze (raw events)  
                     ↓  
        Silver (validated & deduplicated)  
                     ↓  
           Bad (quarantined invalid events)

## Key Design Decisions
- Kafka used as a durable event backbone to decouple producers and consumers
- Consumer groups used for offset tracking and safe restarts
- Offset reset enables replay for recovery and reprocessing
- Bronze/Silver/Bad pattern protects downstream consumers
- Deduplication by `event_id` ensures idempotent processing on replay

## Tech Stack
- Kafka (Docker)
- Python (kafka-python)
- JSON
- Enterprise data quality patterns

## How to Run Locally
1. Start Kafka:
     docker compose up -d

2. Create topic:
    
    docker exec -it kafka kafka-topics --bootstrap-server localhost:9092
   --create --topic train-status-events --partitions 3 --replication-factor 1

3. Produce events:
     python kafka/producer.py

4. Consume and validate:
    python kafka/consumer_validate.py

## What This Demonstrates
- Event-driven integration patterns
- Safe replay without duplicating curated data
- Data quality enforcement and quarantine
- Production-oriented thinking over toy examples
