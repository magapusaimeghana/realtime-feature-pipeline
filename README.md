# Real-Time Feature Store Pipeline

## Overview

This project implements a real-time feature engineering pipeline using Kafka, Docker, and a feature store dashboard. The system continuously simulates user interactions, processes streaming events, computes user-level behavioral features, and exposes them through a dashboard for real-time inspection.

The architecture demonstrates a production-style streaming workflow including event ingestion, feature computation, storage, and visualization.

---

## Architecture

Producer → Kafka Topics → Feature Processing Service → Feature Store Topic → Dashboard

### Components

#### Producer

Generates synthetic user interaction events and content metadata.

Topics:

* user-events
* content-metadata

#### Kafka

Acts as the central event streaming platform.

#### Feature Processing Service

Consumes user events and computes real-time features including:

* click_rate
* avg_dwell_time_ms
* total_events

Publishes computed features to:

* feature-store

Publishes monitoring metrics to:

* flink-metrics

#### Dashboard

Provides:

* Entity lookup
* Feature freshness monitoring
* Watermark tracking
* Real-time feature visualization

---

## Project Structure

realtime-feature-pipeline/

├── docker-compose.yml

├── .env.example

├── README.md

├── ANALYSIS.md

├── submission.json

├── producer/

│   ├── Dockerfile

│   ├── requirements.txt

│   └── app.py

├── flink-job/

│   ├── Dockerfile

│   ├── requirements.txt

│   └── feature_job.py

├── dashboard/

│   ├── Dockerfile

│   ├── backend.py

│   ├── consumer.py

│   ├── feature_store.py

│   └── templates/

│       └── index.html

└── scripts/

```
└── create-topics.sh
```

---

## Kafka Topics

### user-events

Stores user interaction events.

Example:

{
"user_id": "user_1",
"content_id": "content_5",
"event_type": "click",
"dwell_time_ms": 10000,
"timestamp": "2026-06-05T10:00:00Z"
}

### content-metadata

Stores metadata associated with content.

### feature-store

Stores computed features.

Example:

{
"entity_id": "user_1",
"feature_name": "click_rate",
"feature_value": 0.42,
"computed_at": "2026-06-05T10:00:00Z"
}

### flink-metrics

Stores operational metrics.

---

## Features Generated

### click_rate

click_events / total_events

### avg_dwell_time_ms

Average dwell time across all observed events.

### total_events

Total number of observed events per user.

---

## Environment Variables

Create a .env file using .env.example.

KAFKA_BOOTSTRAP_SERVERS=kafka:9092

USER_EVENTS_TOPIC=user-events

CONTENT_METADATA_TOPIC=content-metadata

FEATURE_STORE_TOPIC=feature-store

METRICS_TOPIC=flink-metrics

DASHBOARD_PORT=8501

---

## Running the Project

### Build

docker compose build

### Start

docker compose up -d

### Verify Containers

docker compose ps

### View Logs

docker compose logs producer

docker compose logs flink-job

docker compose logs dashboard

---

## Dashboard

Open:

http://localhost:8501

Example entity IDs:

* user_1
* user_2
* user_3
* user_4

Dashboard displays:

* Latest feature values
* Feature freshness
* Watermark information
* Pipeline status

---

## Monitoring

### Verify User Events

docker exec -it kafka bash

kafka-console-consumer 
--bootstrap-server localhost:9092 
--topic user-events

### Verify Feature Store

kafka-console-consumer 
--bootstrap-server localhost:9092 
--topic feature-store

---

## Shutdown

docker compose down

Remove volumes:

docker compose down -v

---

## Future Improvements

* Event-time window processing
* Sliding and tumbling windows
* Feature expiration policies
* Stream-table joins
* Stateful Flink operators
* Checkpointing and recovery
* Redis or online feature store integration
* Kubernetes deployment


