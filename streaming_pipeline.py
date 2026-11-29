"""End-to-end streaming pipeline (final project, part 1).

1. Read athletes' physical data from MySQL (olympic_dataset.athlete_bio).
2. Keep only rows where height and weight are present and numeric.
3. Read competition results from the input Kafka topic.
4. Join the results stream with the bio data on athlete_id.
5. Average height and weight per sport, medal, sex and country_noc, plus a timestamp.
6. foreachBatch: write each micro-batch to (a) the output Kafka topic and (b) MySQL.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

import config
from spark_session import build_spark, read_mysql

spark = build_spark("AthleteStreamingPipeline")

# --- 1. Bio data from MySQL ---------------------------------------------------
bio_df = read_mysql(spark, config.SOURCE_DB, config.BIO_TABLE)

# --- 2. Filter: height and weight must be non-empty numbers -----------------
bio_df = (
    bio_df
    .withColumn("height", F.col("height").cast("double"))
    .withColumn("weight", F.col("weight").cast("double"))
    .filter(F.col("height").isNotNull() & F.col("weight").isNotNull())
    .select("athlete_id", "sex", "country_noc", "height", "weight")
)

# --- 3. Competition results from Kafka ---------------------------------------
event_schema = StructType([
    StructField("edition", StringType()),
    StructField("edition_id", StringType()),
    StructField("country_noc", StringType()),
    StructField("sport", StringType()),
    StructField("event", StringType()),
    StructField("result_id", StringType()),
    StructField("athlete", StringType()),
    StructField("athlete_id", StringType()),
    StructField("pos", StringType()),
    StructField("medal", StringType()),
    StructField("isTeamSport", StringType()),
])

events_stream = (
    spark.readStream.format("kafka")
    .options(**config.spark_kafka_options())
    .option("subscribe", config.INPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 5000)
    .option("failOnDataLoss", "false")
    .load()
    # JSON -> DataFrame: every JSON field becomes its own column
    .select(F.from_json(F.col("value").cast("string"), event_schema).alias("e"))
    .select("e.*")
    # No medal is a valid target value too
    .withColumn("medal", F.coalesce(F.col("medal"), F.lit("nan")))
)

# --- 4. Join stream with static bio data on athlete_id -----------------------
# Both sides have athlete_id and country_noc: keep the event's athlete_id and the bio's country_noc.
joined = events_stream.join(
    bio_df,
    events_stream.athlete_id.cast("int") == bio_df.athlete_id.cast("int"),
    "inner",
).drop(bio_df.athlete_id).drop(events_stream.country_noc)

# --- 5. Aggregate ------------------------------------------------------------
aggregated = (
    joined
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.avg("height").alias("avg_height"),
        F.avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)


# --- 6. Fan-out each micro-batch to Kafka and MySQL ---------------------------
def foreach_batch_function(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df.persist()
    print(f"Batch {batch_id}: {batch_df.count()} rows")
    batch_df.show(10, truncate=False)

    # a) output Kafka topic
    (
        batch_df
        .select(F.to_json(F.struct(*batch_df.columns)).alias("value"))
        .write.format("kafka")
        .options(**config.spark_kafka_options())
        .option("topic", config.OUTPUT_TOPIC)
        .save()
    )

    # b) MySQL
    (
        batch_df.write.format("jdbc")
        .option("url", config.jdbc_url(config.TARGET_DB))
        .option("driver", config.JDBC_DRIVER)
        .option("dbtable", config.TARGET_TABLE)
        .option("user", config.MYSQL_USER)
        .option("password", config.MYSQL_PASSWORD)
        .mode("append")
        .save()
    )
    batch_df.unpersist()


(
    aggregated.writeStream
    .foreachBatch(foreach_batch_function)
    .outputMode("update")
    .option("checkpointLocation", config.CHECKPOINT_DIR)
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination()
)
