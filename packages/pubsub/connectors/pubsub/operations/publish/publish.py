"""pubsub connector — publish."""
from __future__ import annotations

from aurora_engine.connector_helper import get_connector_config

from connectors.pubsub import client


def run(input: dict, context: dict) -> dict:
    config = get_connector_config("pubsub", input["pubsub_alias"])
    return client.publish(config, input["topic"], input["data"], attributes=input.get("attributes"))
