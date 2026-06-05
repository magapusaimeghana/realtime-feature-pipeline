import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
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

CONTENT_METADATA_TOPIC = os.getenv(
    "CONTENT_METADATA_TOPIC",
    "content-metadata"
)

FEATURE_STORE_TOPIC = os.getenv(
    "FEATURE_STORE_TOPIC",
    "feature-store"
)


producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v:
        json.dumps(v).encode("utf-8"),
    key_serializer=lambda k:
        k.encode("utf-8") if k else None
)


TEST_USER_ID = "user_1"
TEST_CONTENT_ID = "content_1"


USERS = [
    "user_1",
    "user_2",
    "user_3",
    "user_4",
    "user_5",
    "user_6",
    "user_7",
    "user_8",
]


CATEGORIES = [
    "sports",
    "movies",
    "technology",
    "finance",
    "news",
    "music"
]

CONTENT_IDS = [
    f"content_{i}"
    for i in range(1, 31)
]

CREATORS = [
    f"creator_{i}"
    for i in range(1, 11)
]


ARCHETYPES = {
    "binge_watcher": {
        "view": 70,
        "click": 15,
        "like": 10,
        "share": 5
    },
    "news_scanner": {
        "view": 45,
        "click": 40,
        "like": 10,
        "share": 5
    },
    "social_user": {
        "view": 35,
        "click": 30,
        "like": 20,
        "share": 15
    }
}

USER_ARCHETYPE = {
    user: random.choice(
        list(ARCHETYPES.keys())
    )
    for user in USERS
}


def iso_now():
    return datetime.now(
        timezone.utc
    ).isoformat()

def generate_event_type(user):

    profile = USER_ARCHETYPE[user]

    choices = ARCHETYPES[profile]

    return random.choices(
        population=list(choices.keys()),
        weights=list(choices.values()),
        k=1
    )[0]


def publish_metadata():

    print("Publishing metadata...")

    for content_id in CONTENT_IDS:

        payload = {
            "content_id": content_id,
            "category": random.choice(
                CATEGORIES
            ),
            "creator_id": random.choice(
                CREATORS
            ),
            "publish_timestamp":
                datetime.now(
                    timezone.utc
                ).isoformat()
        }

        producer.send(
            CONTENT_METADATA_TOPIC,
            key=content_id,
            value=payload
        )

    producer.flush()

    print(
        f"Published {len(CONTENT_IDS)} metadata records"
    )


def generate_timestamp():

    current_time = datetime.now(
        timezone.utc
    )

    late_probability = 0.05

    if random.random() < late_probability:

        late_seconds = random.randint(
            35,
            90
        )

        late_time = current_time - timedelta(
            seconds=late_seconds
        )

        return late_time.isoformat()

    return current_time.isoformat()


def generate_event():

    user = random.choice(USERS)

    content_id = random.choice(
        CONTENT_IDS
    )

    event_type = generate_event_type(
        user
    )

    dwell_time = random.randint(
        500,
        120000
    )

    return {
        "user_id": user,
        "content_id": content_id,
        "event_type": event_type,
        "dwell_time_ms": dwell_time,
        "timestamp": generate_timestamp()
    }


def start_event_stream():

    print(
        "Starting accelerated user simulation..."
    )

    total_events = 0

    while True:

        batch_size = random.randint(
            5,
            15
        )

        for _ in range(batch_size):

            event = generate_event()

            producer.send(
                USER_EVENTS_TOPIC,
                value=event
            )

            total_events += 1

        producer.flush()

        print(
            f"Produced batch. "
            f"Total events={total_events}"
        )

        # accelerated simulation
        time.sleep(1)


if __name__ == "__main__":

    print(
        "Waiting for Kafka startup..."
    )

    time.sleep(20)

    publish_metadata()

    start_event_stream()