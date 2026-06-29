"""Shared client for the `pubsub` connector (google-cloud-pubsub)."""
from __future__ import annotations

import json
from typing import Any

from google.cloud import pubsub_v1
from google.oauth2 import service_account


def _creds(config: dict[str, Any]):
    raw = config["service_account_json"]
    info = json.loads(raw) if isinstance(raw, str) else raw
    return service_account.Credentials.from_service_account_info(info)


def publish(config, topic, data, attributes=None):
    publisher = pubsub_v1.PublisherClient(credentials=_creds(config))
    topic_path = publisher.topic_path(config["project_id"], topic)
    payload = data.encode("utf-8") if isinstance(data, str) else         (data if isinstance(data, (bytes, bytearray)) else json.dumps(data).encode("utf-8"))
    future = publisher.publish(topic_path, payload, **(attributes or {}))
    return {"message_id": future.result(timeout=30)}


def pull(config, subscription, max_messages=10):
    subscriber = pubsub_v1.SubscriberClient(credentials=_creds(config))
    sub_path = subscriber.subscription_path(config["project_id"], subscription)
    resp = subscriber.pull(request={"subscription": sub_path, "max_messages": int(max_messages)})
    out, ack_ids = [], []
    for rm in resp.received_messages:
        ack_ids.append(rm.ack_id)
        raw = rm.message.data
        try:
            value = json.loads(raw.decode("utf-8"))
        except Exception:  # noqa: BLE001
            value = raw.decode("utf-8", errors="replace")
        out.append({"message_id": rm.message.message_id, "data": value,
                    "attributes": dict(rm.message.attributes)})
    if ack_ids:
        subscriber.acknowledge(request={"subscription": sub_path, "ack_ids": ack_ids})
    return {"messages": out, "count": len(out)}


def test_connection(config: dict[str, Any]) -> dict[str, Any]:
    try:
        _creds(config)
        return {"ok": True}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": str(exc)}
