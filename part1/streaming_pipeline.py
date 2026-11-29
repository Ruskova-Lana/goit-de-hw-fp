"""Фінальний проєкт, частина 1: End-to-End Streaming Pipeline.

Етап 1: зчитування фізичних показників атлетів з MySQL (olympic_dataset.athlete_bio).
Етап 2: фільтрація рядків, де зріст або вага порожні чи не є числами.
Етап 3: зчитування результатів змагань з Kafka-топіку і перетворення JSON у DataFrame
        (запис у топік з MySQL - у produce_events_to_kafka.py).
Етап 4: об'єднання з біологічними даними за ключем athlete_id.
Етап 5: середній зріст і вага для кожного виду спорту, медалі, статі, країни + timestamp.
Етап 6: стрим через forEachBatch у а) вихідний Kafka-топік, b) базу даних MySQL.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

import config
from spark_session import build_spark, read_mysql

spark = build_spark("AthleteStreamingPipeline")

# Етап 1: зчитування даних фізичних показників атлетів з MySQL-таблиці athlete_bio
bio_df = read_mysql(spark, config.SOURCE_DB, config.BIO_TABLE)

# Етап 2: фільтрація - відкидаємо рядки, де зріст або вага порожні чи не є числами
# (cast у double дає null для порожніх і нечислових значень)
bio_df = (
    bio_df
    .withColumn("height", F.col("height").cast("double"))
    .withColumn("weight", F.col("weight").cast("double"))
    .filter(F.col("height").isNotNull() & F.col("weight").isNotNull())
    .select("athlete_id", "sex", "country_noc", "height", "weight")
)

# Етап 3: зчитування даних з результатами змагань з Kafka-топіку athlete_event_results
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
    .option("maxOffsetsPerTrigger", 50000)
    .option("failOnDataLoss", "false")
    .load()
    # Етап 3: перетворення JSON у DataFrame - кожне поле JSON стає окремою колонкою
    .select(F.from_json(F.col("value").cast("string"), event_schema).alias("e"))
    .select("e.*")
    # Відсутність медалі - теж валідне значення target
    .withColumn("medal", F.coalesce(F.col("medal"), F.lit("nan")))
)

# Етап 4: об'єднання результатів змагань з Kafka з біологічними даними з MySQL за ключем athlete_id
# (обидві таблиці мають athlete_id і country_noc - лишаємо по одній колонці)
joined = events_stream.join(
    bio_df,
    events_stream.athlete_id.cast("int") == bio_df.athlete_id.cast("int"),
    "inner",
).drop(bio_df.athlete_id).drop(events_stream.country_noc)

# Етап 5: середній зріст і вага для кожного виду спорту, типу медалі (або її відсутності),
# статі та країни (country_noc) + timestamp, коли зроблено розрахунок
aggregated = (
    joined
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.avg("height").alias("avg_height"),
        F.avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)


# Етап 6: обробка кожного мікробатчу через forEachBatch (FanOut: Kafka + MySQL)
def foreach_batch_function(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    batch_df.persist()
    print(f"Batch {batch_id}: {batch_df.count()} rows")
    batch_df.show(10, truncate=False)

    # Етап 6.а): запис у вихідний Kafka-топік
    (
        batch_df
        .select(F.to_json(F.struct(*batch_df.columns)).alias("value"))
        .write.format("kafka")
        .options(**config.spark_kafka_options())
        .option("topic", config.OUTPUT_TOPIC)
        .save()
    )

    # Етап 6.b): запис у базу даних MySQL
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


# Етап 6: запуск стриму з forEachBatch
(
    aggregated.writeStream
    .foreachBatch(foreach_batch_function)
    .outputMode("update")
    .option("checkpointLocation", config.CHECKPOINT_DIR)
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination()
)
