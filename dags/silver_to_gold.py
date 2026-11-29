"""Крок 3. Silver -> Gold.

- зчитує дві таблиці із silver layer (athlete_bio, athlete_event_results);
- об'єднує їх за athlete_id;
- рахує середній зріст і вагу для кожного виду спорту, типу медалі (або її відсутності),
  статі та країни (country_noc) і додає timestamp розрахунку;
- записує таблицю в папку gold/avg_stats.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datalake_config import GOLD_DIR, SILVER_DIR  # noqa: E402

spark = SparkSession.builder.appName("SilverToGold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Зчитування двох таблиць із silver layer
bio_df = spark.read.parquet(os.path.join(SILVER_DIR, "athlete_bio"))
events_df = spark.read.parquet(os.path.join(SILVER_DIR, "athlete_event_results"))

# weight і height приводимо до числового типу; рядки без числових значень відкидаємо
bio_df = (
    bio_df
    .withColumn("height", F.col("height").cast("double"))
    .withColumn("weight", F.col("weight").cast("double"))
    .filter(F.col("height").isNotNull() & F.col("weight").isNotNull())
    .select("athlete_id", "sex", "country_noc", "height", "weight")
)

events_df = (
    events_df
    .select("athlete_id", "sport", "medal")
    # відсутність медалі - теж значення target
    .withColumn("medal", F.coalesce(F.col("medal"), F.lit("nan")))
)

# Об'єднання за athlete_id (country_noc беремо з athlete_bio)
joined_df = events_df.join(bio_df, on="athlete_id", how="inner")

# Перетворення: середні зріст і вага + timestamp розрахунку
gold_df = (
    joined_df
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.avg("height").alias("avg_height"),
        F.avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)

# Запис таблиці в папку gold
output_path = os.path.join(GOLD_DIR, "avg_stats")
gold_df.write.mode("overwrite").parquet(output_path)

gold_df = spark.read.parquet(output_path)
print(f"Gold table avg_stats: {gold_df.count()} rows -> {output_path}")
gold_df.show(20, truncate=False)

spark.stop()
