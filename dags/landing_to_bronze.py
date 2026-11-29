"""Крок 1. Landing -> Bronze.

- завантажує файли athlete_bio та athlete_event_results з ftp-сервера в оригінальному форматі csv (landing);
- читає csv за допомогою Spark і зберігає у форматі parquet (bronze/{table}).
"""
import os
import sys

import requests
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datalake_config import BRONZE_DIR, FTP_URL, LANDING_DIR, TABLES  # noqa: E402


# Завантаження файлу з ftp-сервера в landing zone (оригінальний формат csv)
def download_data(local_file_path):
    downloading_url = FTP_URL + os.path.basename(local_file_path) + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url, timeout=300)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        # Open the local file in write-binary mode and write the content of the response to it
        with open(local_file_path + ".csv", "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {local_file_path}.csv")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")


spark = SparkSession.builder.appName("LandingToBronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
os.makedirs(LANDING_DIR, exist_ok=True)

for table in TABLES:
    # Landing: csv з ftp-сервера
    landing_path = os.path.join(LANDING_DIR, table)
    download_data(landing_path)

    # Bronze: читаємо csv Spark-ом і зберігаємо в parquet
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)   # деякі текстові поля містять переноси рядків
        .option("quote", '"')
        .option("escape", '"')
        .csv(landing_path + ".csv")
    )
    # athlete_event_results.csv починається з UTF-8 BOM, який потрапляє в назву першої колонки
    df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])

    output_path = os.path.join(BRONZE_DIR, table)
    df.write.mode("overwrite").parquet(output_path)

    print(f"Bronze table {table}: {df.count()} rows -> {output_path}")
    df.show(10, truncate=False)

spark.stop()
