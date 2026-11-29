"""Step 1. Create Kafka topics."""

import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import (
    MY_NAME,
    TOPIC_SENSORS,
    TOPIC_ALERTS,
    connection_kwargs,
)

admin_client = KafkaAdminClient(**connection_kwargs())

# num_partitions=2 — data can be read in parallel by two consumers of one group
# replication_factor=1 — the training cluster has a single broker, so no extra copies
new_topics = [
    NewTopic(name=name, num_partitions=2, replication_factor=1)
    for name in (TOPIC_SENSORS, TOPIC_ALERTS)
]

for topic in new_topics:
    try:
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"Topic '{topic.name}' created successfully.")
    except TopicAlreadyExistsError:
        print(f"Topic '{topic.name}' already exists.")
    except Exception as e:
        print(f"An error occurred while creating '{topic.name}': {e}")

# Topic creation is asynchronous: right after create_topics() the broker metadata
# may not list all new topics yet, so wait (up to ~10 s) until every one is visible
expected = {topic.name for topic in new_topics}
for _ in range(20):
    if expected <= set(admin_client.list_topics()):
        break
    time.sleep(0.5)

# Verification: list only our own topics (this line is needed for the screenshot)
print("\nMy topics:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()
