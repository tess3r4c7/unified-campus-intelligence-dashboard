"""Runtime settings, read from environment variables.

Defaults are for running on the host (Windows) against `docker compose`.
Inside containers, docker-compose.yml overrides the hosts (redpanda:9092, postgres:5432).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "campus.events")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "campus.events.dlq")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "raw-loader")

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://campus:campus@localhost:5433/campus"
)
