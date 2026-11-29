"""Крок 2. Bronze -> Silver.

- зчитує таблиці bronze;
- виконує функцію чистки тексту для всіх текстових колонок;
- робить дедублікацію рядків;
- записує таблиці в папку silver/{table}.
"""
import os
import re
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from datalake_config import BRONZE_DIR, SILVER_DIR, TABLES  # noqa: E402


# Чистка тексту: залишаємо лише латинські літери, цифри та символи , . \ " '
def clean_text(text):
    if text is None:  # порожні значення лишаємо порожніми, а не перетворюємо на рядок "None"
        return None
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())

spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for table in TABLES:
    # Зчитування таблиці bronze
    df = spark.read.parquet(os.path.join(BRONZE_DIR, table))
    rows_before = df.count()

    # Зріст і вага: значення, що не є числом (напр. діапазон ваги "80-82"), замінюємо на null.
    # Інакше чистка тексту видалить "-" і з "80-82" вийде число 8082.
    for col_name in ("height", "weight"):
        if col_name in df.columns and isinstance(df.schema[col_name].dataType, StringType):
            df = df.withColumn(
                col_name,
                F.when(F.trim(F.col(col_name)).rlike(r"^\d+(\.\d+)?$"), F.trim(F.col(col_name))),
            )

    # Чистка тексту для всіх текстових колонок
    text_columns = [field.name for field in df.schema.fields if isinstance(field.dataType, StringType)]
    for col_name in text_columns:
        df = df.withColumn(col_name, clean_text_udf(df[col_name]))

    # Дедублікація рядків
    df = df.dropDuplicates()

    # Запис таблиці в папку silver
    output_path = os.path.join(SILVER_DIR, table)
    df.write.mode("overwrite").parquet(output_path)

    df = spark.read.parquet(output_path)
    print(f"Silver table {table}: {rows_before} rows in bronze -> {df.count()} rows after "
          f"dedup -> {output_path}. Cleaned text columns: {text_columns}")
    df.show(10, truncate=False)

spark.stop()
