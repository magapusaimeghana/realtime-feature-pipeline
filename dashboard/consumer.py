import json
import os
import threading
from datetime import datetime, timezone

from kafka import KafkaConsumer
from dotenv import load_dotenv

from feature_store import store

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

FEATURE_STORE_TOPIC = os.getenv(
    "FEATURE_STORE_TOPIC",
    "feature-store"
)

METRICS_TOPIC = os.getenv(
    "METRICS_TOPIC",
    "flink-metrics"
)


def consume_feature_store():

    consumer = KafkaConsumer(

        FEATURE_STORE_TOPIC,

        bootstrap_servers=
            BOOTSTRAP_SERVERS,

        auto_offset_reset=
            "latest",

        group_id=
            "dashboard-feature-store",

        value_deserializer=
            lambda x:
                json.loads(
                    x.decode("utf-8")
                )
    )

    print(
        f"Listening to "
        f"{FEATURE_STORE_TOPIC}"
    )

    for message in consumer:

        try:

            value = message.value

            entity_id = value.get(
                "entity_id"
            )

            feature_name = value.get(
                "feature_name"
            )

            feature_value = value.get(
                "feature_value"
            )

            computed_at = value.get(
                "computed_at"
            )

            if (
                entity_id and
                feature_name
            ):

                store.update_feature(

                    entity_id=
                        entity_id,

                    feature_name=
                        feature_name,

                    feature_value=
                        feature_value,

                    computed_at=
                        computed_at
                )

        except Exception as e:

            print(
                "Feature consumer error:",
                e
            )


def consume_metrics():

    try:

        consumer = KafkaConsumer(

            METRICS_TOPIC,

            bootstrap_servers=
                BOOTSTRAP_SERVERS,

            auto_offset_reset=
                "latest",

            group_id=
                "dashboard-metrics",

            value_deserializer=
                lambda x:
                    json.loads(
                        x.decode(
                            "utf-8"
                        )
                    )
        )

        print(
            f"Listening to "
            f"{METRICS_TOPIC}"
        )

        for message in consumer:

            try:

                value = message.value

                metric_type = value.get(
                    "metric_type"
                )

                if metric_type == \
                        "watermark":

                    store.set_watermark(
                        value.get(
                            "value"
                        )
                    )

                elif metric_type == \
                        "late_event":

                    store.increment_late_events()

            except Exception as ex:

                print(
                    "Metrics parse error",
                    ex
                )

    except Exception as e:

        print(
            "Metrics consumer "
            "not available:",
            e
        )


def get_watermark_lag():

    metrics = store.get_metrics()

    watermark = metrics.get(
        "current_watermark"
    )

    if watermark is None:

        return None

    try:

        wm_time = (
            datetime.fromisoformat(
                watermark.replace(
                    "Z",
                    "+00:00"
                )
            )
        )

        now = datetime.now(
            timezone.utc
        )

        lag = (
            now - wm_time
        ).total_seconds()

        return int(lag)

    except Exception:

        return None


def start_consumers():

    feature_thread = threading.Thread(

        target=
            consume_feature_store,

        daemon=True
    )

    metrics_thread = threading.Thread(

        target=
            consume_metrics,

        daemon=True
    )

    feature_thread.start()

    metrics_thread.start()

    print(
        "Dashboard Kafka "
        "Consumers Started"
    )