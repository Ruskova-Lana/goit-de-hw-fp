"""Shared settings for part 1. Values come from environment variables / .env (see .env.example)."""
import os

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(PROJECT_DIR, ".env"))
except ImportError:
    pass

# --- MySQL -------------------------------------------------------------------
MYSQL_HOST = os.getenv("MYSQL_HOST", "mysql")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_USER = os.environ["MYSQL_USER"]
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]

SOURCE_DB = os.getenv("MYSQL_DATABASE", "olympic_dataset")
TARGET_DB = SOURCE_DB  # the result table lives in the same database
BIO_TABLE = "athlete_bio"
EVENTS_TABLE = "athlete_event_results"
TARGET_TABLE = os.getenv("MYSQL_TARGET_TABLE", "athlete_enriched_agg")

JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"  # jar is in the Spark image (docker/spark/Dockerfile)


def jdbc_url(db: str) -> str:
    return f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{db}?rewriteBatchedStatements=true"


# --- Kafka (local broker, no authentication) ---------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "athlete_event_results")
OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "athlete_enriched_agg")


def spark_kafka_options() -> dict:
    return {"kafka.bootstrap.servers": KAFKA_BOOTSTRAP}


# --- Paths -------------------------------------------------------------------
DATA_DIR = os.path.join(PROJECT_DIR, "data")
CSV_BASE_URL = "https://ftp.goit.study/neoversity"
CHECKPOINT_DIR = os.path.join(PROJECT_DIR, "checkpoint", "enriched_athlete_avg")
