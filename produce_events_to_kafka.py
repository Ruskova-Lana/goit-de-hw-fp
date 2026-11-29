"""Step 3 (part a): read competition results from MySQL and publish them to the input Kafka topic.

This simulates the upstream system that feeds results into Kafka.
"""
from pyspark.sql import functions as F

import config
from spark_session import build_spark, read_mysql

spark = build_spark("EventsMySQLToKafka")

events_df = read_mysql(spark, config.SOURCE_DB, config.EVENTS_TABLE)
print(f"Read {events_df.count()} rows from {config.EVENTS_TABLE}")
events_df.show(5, truncate=False)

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
