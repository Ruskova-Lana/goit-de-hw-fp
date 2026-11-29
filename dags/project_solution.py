"""Крок 4. Airflow DAG, який послідовно запускає три Spark jobs:
landing_to_bronze -> bronze_to_silver -> silver_to_gold.
"""
import os
from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

DAGS_DIR = os.path.dirname(os.path.abspath(__file__))

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 11, 1),
}

with DAG(
    dag_id="ruslana_fp_batch_datalake",
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=["ruslana", "final_project"],
) as dag:

    landing_to_bronze = SparkSubmitOperator(
        application=os.path.join(DAGS_DIR, "landing_to_bronze.py"),
        task_id="landing_to_bronze",
        name="landing_to_bronze",
        conn_id="spark_default",
        verbose=1,
    )

    bronze_to_silver = SparkSubmitOperator(
        application=os.path.join(DAGS_DIR, "bronze_to_silver.py"),
        task_id="bronze_to_silver",
        name="bronze_to_silver",
        conn_id="spark_default",
        verbose=1,
    )

    silver_to_gold = SparkSubmitOperator(
        application=os.path.join(DAGS_DIR, "silver_to_gold.py"),
        task_id="silver_to_gold",
        name="silver_to_gold",
        conn_id="spark_default",
        verbose=1,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
