"""pubsub connector — pull."""
from __future__ import annotations

from aurora_engine.connector_helper import get_connector_config

from connectors.pubsub import client


def run(input: dict, context: dict) -> dict:
    config = get_connector_config("pubsub", input["pubsub_alias"])
    return client.pull(config, input["subscription"], max_messages=input.get("max_messages", 10))
