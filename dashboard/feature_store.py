import threading
from datetime import datetime, timezone


class FeatureStore:

    def __init__(self):

        self.lock = threading.Lock()

        self.features = {}

        self.metrics = {

            "last_feature_update": None,

            "late_events_dropped": 0,

            "current_watermark": None
        }

    
    def update_feature(
        self,
        entity_id,
        feature_name,
        feature_value,
        computed_at
    ):

        with self.lock:

            if entity_id not in self.features:

                self.features[entity_id] = {}

            self.features[entity_id][feature_name] = {

                "value": feature_value,

                "computed_at": computed_at
            }

            self.metrics[
                "last_feature_update"
            ] = computed_at

    
    def get_entity_features(
        self,
        entity_id
    ):

        with self.lock:

            return self.features.get(
                entity_id,
                {}
            )

    
    def feature_freshness_seconds(
        self,
        entity_id,
        feature_name
    ):

        with self.lock:

            if (
                entity_id not in self.features
                or
                feature_name
                not in self.features[
                    entity_id
                ]
            ):
                return None

            ts = self.features[
                entity_id
            ][feature_name][
                "computed_at"
            ]

            try:

                feature_time = datetime.fromisoformat(
                    ts.replace(
                        "Z",
                        "+00:00"
                    )
                )

                now = datetime.now(
                    timezone.utc
                )

                return int(
                    (
                        now -
                        feature_time
                    ).total_seconds()
                )

            except Exception:

                return None

    
    def set_watermark(
        self,
        watermark
    ):

        with self.lock:

            self.metrics[
                "current_watermark"
            ] = watermark

    def increment_late_events(
        self
    ):

        with self.lock:

            self.metrics[
                "late_events_dropped"
            ] += 1

    def get_metrics(
        self
    ):

        with self.lock:

            return dict(
                self.metrics
            )


store = FeatureStore()