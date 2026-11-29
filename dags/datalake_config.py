"""Shared paths for the batch data lake (landing -> bronze -> silver -> gold).

The project folder is mounted at /opt/project in the Airflow, spark-master and spark-worker
containers, so the same paths work for the driver and the executors.
"""
import os

PROJECT_DIR = os.getenv("PROJECT_DIR", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATALAKE_DIR = os.path.join(PROJECT_DIR, "datalake")

LANDING_DIR = os.path.join(DATALAKE_DIR, "landing")
BRONZE_DIR = os.path.join(DATALAKE_DIR, "bronze")
SILVER_DIR = os.path.join(DATALAKE_DIR, "silver")
GOLD_DIR = os.path.join(DATALAKE_DIR, "gold")

TABLES = ["athlete_bio", "athlete_event_results"]
FTP_URL = "https://ftp.goit.study/neoversity/"
