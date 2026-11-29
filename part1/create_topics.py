"""Створення вхідного та вихідного Kafka-топіків (ідемпотентно)."""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

import config

admin = KafkaAdminClient(bootstrap_servers=config.KAFKA_BOOTSTRAP)

for name in (config.INPUT_TOPIC, config.OUTPUT_TOPIC):
    try:
        admin.create_topics([NewTopic(name=name, num_partitions=2, replication_factor=1)])
        print(f"Created topic {name}")
    except TopicAlreadyExistsError:
        print(f"Topic {name} already exists")

print("Topics:", sorted(t for t in admin.list_topics() if not t.startswith("__")))
admin.close()
