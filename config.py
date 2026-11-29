"""Shared configuration. Secrets come from environment variables (see .env.example)."""
import os

import pyspark

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# --- MySQL -------------------------------------------------------------------
MYSQL_HOST = os.getenv("MYSQL_HOST", "217.61.57.46")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_USER = os.getenv("MYSQL_USER", "")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")

SOURCE_DB = os.getenv("MYSQL_SOURCE_DB", "olympic_dataset")
BIO_TABLE = "athlete_bio"
EVENTS_TABLE = "athlete_event_results"

# Your own database/table where aggregated results are written
TARGET_DB = os.getenv("MYSQL_TARGET_DB", "neo_data")
TARGET_TABLE = os.getenv("MYSQL_TARGET_TABLE", "athlete_enriched_agg")

JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
JDBC_JAR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mysql-connector-j-8.0.32.jar")


def jdbc_url(db: str) -> str:
    return f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{db}"


# --- Kafka -------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "77.81.230.104:9092")
KAFKA_USER = os.getenv("KAFKA_USER", "")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD", "")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")

TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "ruslana")
INPUT_TOPIC = f"{TOPIC_PREFIX}_athlete_event_results"
OUTPUT_TOPIC = f"{TOPIC_PREFIX}_enriched_athlete_avg"


def spark_kafka_options() -> dict:
    """Options passed to Spark's kafka source/sink (prefixed with 'kafka.')."""
    opts = {"kafka.bootstrap.servers": KAFKA_BOOTSTRAP}
    if KAFKA_USER:
        opts.update({
            "kafka.security.protocol": KAFKA_SECURITY_PROTOCOL,
            "kafka.sasl.mechanism": KAFKA_SASL_MECHANISM,
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";'
            ),
        })
    return opts


# --- Spark -------------------------------------------------------------------
# Spark 4.x is built with Scala 2.13, Spark 3.x with Scala 2.12.
_SCALA = "2.13" if pyspark.__version__.startswith("4") else "2.12"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_{_SCALA}:{pyspark.__version__}"

CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "checkpoint/enriched_athlete_avg")
