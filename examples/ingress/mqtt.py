"""MQTT with paho-mqtt: QoS 1, acknowledged by hand after persisting.

MQTT has no message id that lasts, so every payload carries its own `id`, and publishers use QoS 1. It has no
negative acknowledgement either: what is not acknowledged comes again when the same session connects anew, so a retry
disconnects and reconnects. The session needs a fixed `client_id`, and the broker limits how much it keeps for a
client that is away. The application replaces the address, TLS and login, the names and the dead-letter sink. The
network loop waits while an object is written: a write longer than the keepalive costs the connection and repeats the
message.
"""

import threading
from typing import Any

from ingress.handler import Ingress, Outcome


def settle(ingress: Ingress, client: Any, message: Any, *, source: str) -> bool:
    """Acknowledge the message, or say False: then only a new connection brings it again."""
    if ingress.receive(source, message.payload) is Outcome.RETRY:
        return False
    client.ack(message.mid, message.qos)
    return True


def make_client(ingress: Ingress, *, source: str, topic: str, client_id: str) -> Any:
    from paho.mqtt import client as paho
    from paho.mqtt.enums import CallbackAPIVersion

    client = paho.Client(CallbackAPIVersion.VERSION2, client_id=client_id, clean_session=False, manual_ack=True)

    def on_connect(connected: Any, *_: Any) -> None:
        connected.subscribe(topic, qos=1)

    def on_message(connected: Any, userdata: Any, message: Any) -> None:
        if not settle(ingress, connected, message, source=source):
            connected.disconnect()

    client.on_connect = on_connect
    client.on_message = on_message
    return client


def consume(client: Any, host: str, port: int, *, stop: threading.Event, retry_seconds: float = 5.0) -> None:
    """Run until `stop` is set and `client.disconnect()` is called, from another thread."""
    while not stop.is_set():
        client.connect_async(host, port, keepalive=60)
        client.loop_forever(retry_first_connection=True)
        stop.wait(retry_seconds)
