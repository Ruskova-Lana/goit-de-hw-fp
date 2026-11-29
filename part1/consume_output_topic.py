"""Перевірка результату Етапу 6.а): виведення на екран даних з вихідного Kafka-топіку.

Запускається, поки працює streaming_pipeline.py (або після нього). Скриншот цього виводу
додається до здачі проєкту.
"""
import json
import sys

from kafka import KafkaConsumer

import config

limit = int(sys.argv[1]) if len(sys.argv) > 1 else 30

consumer = KafkaConsumer(
    config.OUTPUT_TOPIC,
    bootstrap_servers=config.KAFKA_BOOTSTRAP,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=20000,  # зупинитися, якщо 20 с немає нових повідомлень
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print(f"Reading from topic {config.OUTPUT_TOPIC} (first {limit} messages) ...")
count = 0
for message in consumer:
    print(message.value)
    count += 1
    if count >= limit:
        break

print(f"Printed {count} messages")
consumer.close()
