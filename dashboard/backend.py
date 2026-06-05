import json
from datetime import datetime, timezone

from flask import (
    Flask,
    render_template,
    jsonify,
    request
)

from flask_sock import Sock

from feature_store import store
from consumer import (
    start_consumers,
    get_watermark_lag
)

app = Flask(__name__)

sock = Sock(app)


clients = []


start_consumers()

@app.route("/")
def home():

    return render_template(
        "index.html"
    )


@app.route(
    "/api/entity/<entity_id>"
)
def get_entity(entity_id):

    features = (
        store.get_entity_features(
            entity_id
        )
    )

    response = {

        "entity_id":
            entity_id,

        "features":
            features
    }

    return jsonify(response)

@app.route(
    "/api/freshness/<entity_id>"
)
def get_freshness(entity_id):

    features = (
        store.get_entity_features(
            entity_id
        )
    )

    freshness = {}

    for feature_name in features:

        freshness[
            feature_name
        ] = store.feature_freshness_seconds(

            entity_id,

            feature_name
        )

    return jsonify(freshness)


@app.route(
    "/api/metrics"
)
def metrics():

    metrics_data = (
        store.get_metrics()
    )

    metrics_data[
        "watermark_lag_seconds"
    ] = get_watermark_lag()

    return jsonify(
        metrics_data
    )


@app.route(
    "/api/entities"
)
def list_entities():

    entities = list(
        store.features.keys()
    )

    return jsonify(
        entities
    )


@sock.route("/ws")
def websocket(ws):

    clients.append(ws)

    try:

        while True:

            data = ws.receive()

            if data is None:
                break

    except Exception:

        pass

    finally:

        if ws in clients:

            clients.remove(ws)


def broadcast_update():

    payload = {

        "type":
            "heartbeat",

        "timestamp":
            datetime.now(
                timezone.utc
            ).isoformat()
    }

    disconnected = []

    for client in clients:

        try:

            client.send(
                json.dumps(
                    payload
                )
            )

        except Exception:

            disconnected.append(
                client
            )

    for c in disconnected:

        if c in clients:

            clients.remove(c)


import threading
import time

def heartbeat_loop():

    while True:

        broadcast_update()

        time.sleep(3)

threading.Thread(

    target=heartbeat_loop,

    daemon=True

).start()


if __name__ == "__main__":

    print(
        "Dashboard Started"
    )

    app.run(

        host="0.0.0.0",

        port=8501,

        debug=False
    )