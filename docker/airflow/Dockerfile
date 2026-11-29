FROM apache/airflow:2.10.5-python3.10

# Java is needed by spark-submit (SparkSubmitOperator runs the Spark driver in this container)
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Mount point for the shared datalake volume, owned by the airflow user (uid 50000)
RUN mkdir -p /opt/project/datalake && chown -R 50000:0 /opt/project

USER airflow
# Same Spark and Python versions as the spark-master/worker containers (3.5.5 / Python 3.10)
RUN pip install --no-cache-dir \
      "apache-airflow==2.10.5" \
      apache-airflow-providers-apache-spark \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.10.txt" \
 && pip install --no-cache-dir pyspark==3.5.5
