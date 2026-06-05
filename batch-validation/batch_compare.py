import json
import os
from collections import defaultdict
from datetime import datetime, timezone, timedelta

import pandas as pd
from kafka import KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

USER_EVENTS_TOPIC = os.getenv(
    "USER_EVENTS_TOPIC",
    "user-events"
)

FEATURE_STORE_TOPIC = os.getenv(
    "FEATURE_STORE_TOPIC",
    "feature-store"
)

OUTPUT_FILE = "batch_stream_comparison.csv"


event_consumer = KafkaConsumer(
    USER_EVENTS_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda x:
        json.loads(x.decode("utf-8"))
)

feature_consumer = KafkaConsumer(
    FEATURE_STORE_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda x:
        json.loads(x.decode("utf-8"))
)


print("Loading user events...")

events = []

for msg in event_consumer:

    events.append(msg.value)

    if len(events) >= 10000:
        break

print(f"Loaded {len(events)} events")

if len(events) == 0:
    print("No events found")
    exit()


df = pd.DataFrame(events)

df["timestamp"] = pd.to_datetime(
    df["timestamp"]
)


latest_ts = df["timestamp"].max()

window_start = latest_ts - timedelta(
    hours=1
)

df_window = df[
    df["timestamp"] >= window_start
]


batch_features = []

for user_id, group in df_window.groupby(
    "user_id"
):

    total_events = len(group)

    clicks = len(
        group[
            group["event_type"] == "click"
        ]
    )

    click_rate = (
        clicks / total_events
        if total_events > 0
        else 0
    )

    avg_dwell = (
        group["dwell_time_ms"]
        .mean()
    )

    batch_features.append({
        "entity_id": user_id,
        "feature_name": "click_rate",
        "feature_value":
            round(click_rate, 4)
    })

    batch_features.append({
        "entity_id": user_id,
        "feature_name": "avg_dwell_time",
        "feature_value":
            round(avg_dwell, 2)
    })

batch_df = pd.DataFrame(
    batch_features
)

print(
    f"Computed {len(batch_df)} batch features"
)

print(
    "Loading feature-store values..."
)

stream_features = {}

for msg in feature_consumer:

    value = msg.value

    key = (
        value["entity_id"],
        value["feature_name"]
    )

    stream_features[key] = value

    if len(stream_features) >= 1000:
        break


comparison_rows = []

for _, row in batch_df.iterrows():

    key = (
        row["entity_id"],
        row["feature_name"]
    )

    stream_value = None

    if key in stream_features:

        stream_value = (
            stream_features[key]
            .get("feature_value")
        )

    comparison_rows.append({

        "entity_id":
            row["entity_id"],

        "feature_name":
            row["feature_name"],

        "batch_value":
            row["feature_value"],

        "stream_value":
            stream_value
    })

comparison_df = pd.DataFrame(
    comparison_rows
)


def divergence(batch_val, stream_val):

    try:

        batch_val = float(batch_val)
        stream_val = float(stream_val)

        return abs(
            batch_val - stream_val
        )

    except:
        return None

comparison_df[
    "divergence"
] = comparison_df.apply(
    lambda x:
        divergence(
            x["batch_value"],
            x["stream_value"]
        ),
    axis=1
)

comparison_df.to_csv(
    OUTPUT_FILE,
    index=False
)

print(
    f"Saved comparison report to "
    f"{OUTPUT_FILE}"
)


valid = comparison_df[
    comparison_df["divergence"]
    .notna()
]

if len(valid) > 0:

    avg_divergence = (
        valid["divergence"]
        .mean()
    )

    print(
        f"Average Divergence: "
        f"{avg_divergence:.6f}"
    )

else:

    print(
        "No matching stream features found"
    )

print("Batch validation complete")