"""Підготовка: завантаження CSV-файлів курсу в локальну MySQL-базу olympic_dataset
(таблиці athlete_bio та athlete_event_results). Запускається один раз перед етапами 1-6.
"""
import os
import urllib.request

import config
from spark_session import build_spark

TABLES = [config.BIO_TABLE, config.EVENTS_TABLE]

os.makedirs(config.DATA_DIR, exist_ok=True)
for table in TABLES:
    path = os.path.join(config.DATA_DIR, f"{table}.csv")
    if not os.path.exists(path):
        print(f"Downloading {table}.csv ...")
        urllib.request.urlretrieve(f"{config.CSV_BASE_URL}/{table}.csv", path)

spark = build_spark("LoadCsvToMySQL")

for table in TABLES:
    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)   # some text fields contain line breaks
        .option("quote", '"')
        .option("escape", '"')
        .csv(os.path.join(config.DATA_DIR, f"{table}.csv"))
    )
    # athlete_event_results.csv starts with a UTF-8 BOM, which ends up in the first column name
    df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])

    (
        df.write.format("jdbc")
        .option("url", config.jdbc_url(config.SOURCE_DB))
        .option("driver", config.JDBC_DRIVER)
        .option("dbtable", table)
        .option("user", config.MYSQL_USER)
        .option("password", config.MYSQL_PASSWORD)
        .option("batchsize", 10000)
        .mode("overwrite")
        .save()
    )
    print(f"{table}: loaded {df.count()} rows, columns {df.columns}")

spark.stop()
