"""Idempotent platform bootstrap: data directories, databases and Kafka topics.

Usage: python -m nexusflow.bootstrap   (after `python -m nexusflow.stack up core`)
"""

from __future__ import annotations

import logging

from nexusflow.config import get_settings
from nexusflow.kafka.topics import ensure_topics
from nexusflow.stack import ensure_databases

log = logging.getLogger("nexusflow.bootstrap")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = get_settings()
    for path in (settings.lake_root, settings.checkpoint_root, settings.mlflow_artifact_root):
        path.mkdir(parents=True, exist_ok=True)
    log.info("data directories ready under %s", settings.data_dir)
    ensure_databases(settings)
    topics = ensure_topics(settings.kafka_bootstrap, settings.kafka_topic_partitions)
    log.info("topics ready (created: %s)", ", ".join(topics) or "none")


if __name__ == "__main__":
    main()
