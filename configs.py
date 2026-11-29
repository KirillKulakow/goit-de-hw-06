"""
Shared configuration for all homework scripts.

Targets the local Kafka from docker-compose.yml (start it with: docker compose up -d).
"""

import warnings

# kafka-python 3.x warns about lambda serializers; they work correctly
warnings.filterwarnings("ignore", message=".*does not implement kafka.serializer")

# Your identifier used in topic names
MY_NAME = "kirill_kulakov"

kafka_config = {
    "bootstrap_servers": ["localhost:9092"],
}

# Topic names are prefixed with your name to avoid clashes with other students
TOPIC_SENSORS = f"{MY_NAME}_building_sensors"
TOPIC_ALERTS = f"{MY_NAME}_alerts"


def connection_kwargs():
    """Connection parameters shared by Admin/Producer/Consumer."""
    return {"bootstrap_servers": kafka_config["bootstrap_servers"]}
