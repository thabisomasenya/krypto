ARG SPARK_IMAGE=apache/spark:4.2.1-scala2.13-java21-python3-ubuntu
FROM ${SPARK_IMAGE}

ARG SPARK_VERSION=4.2.1
ARG SCALA_BINARY=2.13
ARG KAFKA_CLIENTS_VERSION=3.9.2
ARG COMMONS_POOL2_VERSION=2.13.1

USER root

# Bake the Kafka connector into the image so the job never needs
# network access to Maven at start-up (no --packages).
RUN set -eux; \
    M=https://repo1.maven.org/maven2; cd /opt/spark/jars; \
    for jar in \
      "org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
      "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    do curl -fsSLO --retry 5 --retry-delay 5 --retry-all-errors --connect-timeout 30 "$M/$jar"; done

# Generous timeouts and retries for slow connections (pyarrow alone is ~40 MB).
# The cache mount keeps finished downloads, so a failed build resumes quickly.
COPY requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip3 install --default-timeout=300 --retries 10 -r /tmp/requirements.txt

COPY app/ /app/
RUN mkdir -p /opt/spark-checkpoints && chown -R spark:spark /opt/spark-checkpoints /app

USER spark
WORKDIR /app
ENV PYTHONPATH=/app \
    PYSPARK_PYTHON=python3 \
    TZ=UTC

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--driver-memory", "1g", \
     "--conf", "spark.driver.extraJavaOptions=-Duser.timezone=UTC", \
     "--conf", "spark.ui.port=4040", \
     "--py-files", "/app/detector.py,/app/sinks.py", \
     "/app/stream_job.py"]
