FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root

# Kafka connector for Structured Streaming + its dependencies, baked in so no download at runtime
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars \
 && wget -q ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar \
 && wget -q ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar \
 && wget -q ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && wget -q ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

# MySQL JDBC driver from the project
COPY mysql-connector-j-8.0.32.jar /opt/spark/jars/

RUN pip install --no-cache-dir kafka-python==2.2.15 python-dotenv==1.0.1

ENV PATH="/opt/spark/bin:${PATH}" \
    PYSPARK_PYTHON=python3
WORKDIR /opt/project
