import json
import os
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

USER_EVENTS_TOPIC = os.getenv(
    "USER_EVENTS_TOPIC",
    "user-events"
)

FEATURE_STORE_TOPIC = os.getenv(
    "FEATURE_STORE_TOPIC",
    "feature-store"
)

METRICS_TOPIC = os.getenv(
    "METRICS_TOPIC",
    "flink-metrics"
)

consumer = KafkaConsumer(
    USER_EVENTS_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="latest",
    group_id="feature-engineering-job",
    value_deserializer=lambda x:
        json.loads(x.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v:
        json.dumps(v).encode("utf-8")
)

user_stats = {}

print("=" * 50)
print("Feature Engineering Job Started")
print("Kafka:", BOOTSTRAP_SERVERS)
print("Input Topic:", USER_EVENTS_TOPIC)
print("Output Topic:", FEATURE_STORE_TOPIC)
print("=" * 50)


def emit_feature(entity_id,
                 feature_name,
                 feature_value):

    payload = {
        "entity_id": entity_id,
        "feature_name": feature_name,
        "feature_value": feature_value,
        "computed_at":
            datetime.now(
                timezone.utc
            ).isoformat()
    }

    producer.send(
        FEATURE_STORE_TOPIC,
        value=payload
    )


def emit_watermark():

    payload = {
        "metric_type": "watermark",
        "value":
            datetime.now(
                timezone.utc
            ).isoformat()
    }

    producer.send(
        METRICS_TOPIC,
        value=payload
    )


while True:

    batch = consumer.poll(
        timeout_ms=1000
    )

    for _, records in batch.items():

        for record in records:

            event = record.value

            user_id = event["user_id"]

            stats = user_stats.setdefault(
                user_id,
                {
                    "events": 0,
                    "clicks": 0,
                    "dwell_sum": 0
                }
            )

            stats["events"] += 1

            if event["event_type"] == "click":
                stats["clicks"] += 1

            stats["dwell_sum"] += \
                event["dwell_time_ms"]

            click_rate = (
                stats["clicks"] /
                stats["events"]
            )

            avg_dwell = (
                stats["dwell_sum"] /
                stats["events"]
            )

            emit_feature(
                user_id,
                "click_rate",
                round(click_rate, 4)
            )

            emit_feature(
                user_id,
                "avg_dwell_time_ms",
                round(avg_dwell, 2)
            )

            emit_feature(
                user_id,
                "total_events",
                stats["events"]
            )

    emit_watermark()

    producer.flush()

    time.sleep(1)