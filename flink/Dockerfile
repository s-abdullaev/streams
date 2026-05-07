# Flink JobManager + TaskManager image with PyFlink and the Kafka
# connector installed. We start from the official Flink image (which
# already ships the JVM-side runtime) and add:
#   - Python + PyFlink for the DataStream API in Python
#   - flink-sql-connector-kafka.jar so jobs can use KafkaSource
FROM flink:1.18.1-scala_2.12-java11

USER root
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
        python3 python3-dev python3-venv \
        ca-certificates curl && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python

# uv-managed venv with PyFlink (matches the major.minor of the base image).
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /usr/local/bin/

ENV VIRTUAL_ENV=/opt/pyflink-venv \
    PATH="/opt/pyflink-venv/bin:${PATH}" \
    UV_LINK_MODE=copy

RUN uv venv $VIRTUAL_ENV --python python3 && \
    uv pip install --no-cache "apache-flink==1.18.1"

# Drop the SQL fat JAR for the Kafka connector into Flink's lib dir
# so PyFlink's KafkaSource works out of the box. The "sql" connector
# bundles kafka-clients + dependencies, so no other JARs are needed.
RUN curl -fL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar

# Restore the unprivileged user that the upstream image uses.
USER flink
