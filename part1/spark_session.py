from pyspark.sql import SparkSession

import config


def build_spark(app_name: str) -> SparkSession:
    # Master (spark://spark-master:7077) is passed by spark-submit; Kafka and MySQL jars are in the image.
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_mysql(spark: SparkSession, db: str, table: str):
    return (
        spark.read.format("jdbc")
        .options(
            url=config.jdbc_url(db),
            driver=config.JDBC_DRIVER,
            dbtable=table,
            user=config.MYSQL_USER,
            password=config.MYSQL_PASSWORD,
        )
        .load()
    )
