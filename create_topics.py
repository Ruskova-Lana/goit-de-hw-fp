"""Create the input and output Kafka topics (idempotent)."""
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

import config

admin = KafkaAdminClient(
    bootstrap_servers=config.KAFKA_BOOTSTRAP,
    security_protocol=config.KAFKA_SECURITY_PROTOCOL if config.KAFKA_USER else "PLAINTEXT",
    sasl_mechanism=config.KAFKA_SASL_MECHANISM if config.KAFKA_USER else None,
    sasl_plain_username=config.KAFKA_USER or None,
    sasl_plain_password=config.KAFKA_PASSWORD or None,
)

for name in (config.INPUT_TOPIC, config.OUTPUT_TOPIC):
    try:
        admin.create_topics([NewTopic(name=name, num_partitions=2, replication_factor=1)])
        print(f"Created topic {name}")
    except TopicAlreadyExistsError:
        print(f"Topic {name} already exists")

print([t for t in admin.list_topics() if t.startswith(config.TOPIC_PREFIX)])
admin.close()
