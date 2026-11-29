"""Етап 3 (частина 1): зчитування даних з MySQL-таблиці athlete_event_results
і запис у Kafka-топік athlete_event_results.

Запускається перед streaming_pipeline.py.
"""
from pyspark.sql import functions as F

import config
from spark_session import build_spark, read_mysql

spark = build_spark("EventsMySQLToKafka")

# Етап 3: зчитування даних з MySQL-таблиці athlete_event_results
events_df = read_mysql(spark, config.SOURCE_DB, config.EVENTS_TABLE)
print(f"Read {events_df.count()} rows from {config.EVENTS_TABLE}")
events_df.show(5, truncate=False)

# Етап 3: запис у Kafka-топік athlete_event_results (кожен рядок - JSON-повідомлення)
(
    events_df
    .select(
        F.col("athlete_id").cast("string").alias("key"),
        F.to_json(F.struct(*events_df.columns)).alias("value"),
    )
    .write.format("kafka")
    .options(**config.spark_kafka_options())
    .option("topic", config.INPUT_TOPIC)
    .save()
)

print(f"Published events to topic {config.INPUT_TOPIC}")
spark.stop()
