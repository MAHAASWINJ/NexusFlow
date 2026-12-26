"""Kafka clients with the platform's authentication applied (local: none; Amazon MSK: IAM, see nexusflow.aws.msk).

Drop-in replacements for ``confluent_kafka.Producer``, ``Consumer`` and ``admin.AdminClient``: every
component builds its clients here, so switching ``KAFKA_AUTH`` needs no other code change.
"""

from __future__ import annotations

from typing import Any

from confluent_kafka import Consumer as _Consumer
from confluent_kafka import Producer as _Producer
from confluent_kafka.admin import AdminClient as _AdminClient


def _with_auth(config: dict[str, Any]) -> dict[str, Any]:
    from nexusflow.aws.msk import client_config

    return {**config, **client_config()}


def Producer(config: dict[str, Any]) -> _Producer:
    return _Producer(_with_auth(config))


def Consumer(config: dict[str, Any]) -> _Consumer:
    return _Consumer(_with_auth(config))


def AdminClient(config: dict[str, Any]) -> _AdminClient:
    return _AdminClient(_with_auth(config))
