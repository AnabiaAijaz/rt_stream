# syntax=docker/dockerfile:1
#
# Flink for the rt-stream jobs: the official image plus the jars they need in
# lib/. Built by `make flink-image`, which passes the versions from app/Makefile.
# The S3 plugin already ships in the image's opt/ (enabled by the compose
# services); settings that depend on TARGET (S3 endpoint and credentials) come
# from the environment at start, so one image serves every TARGET.

ARG FLINK_VERSION=2.2.1
ARG JAVA_VERSION=17

# --- Kinesis connector, built from flink-connector-aws at a pinned commit, and
# the Parquet format jars from Maven Central (checksums verified by Maven) ---
FROM maven:3.9-eclipse-temurin-${JAVA_VERSION} AS jars
ARG FLINK_VERSION
ARG HADOOP_VERSION=3.3.6
ARG AWS_CONNECTOR_REPO=https://github.com/apache/flink-connector-aws.git
ARG AWS_CONNECTOR_COMMIT=06f126f227b338de5ef41f96fadff4feea63a7a4

WORKDIR /src
RUN git init -q . \
    && git remote add origin "$AWS_CONNECTOR_REPO" \
    && git fetch -q --depth 1 origin "$AWS_CONNECTOR_COMMIT" \
    && git checkout -q FETCH_HEAD

ARG KINESIS_MODULE=flink-connector-aws/flink-sql-connector-aws-kinesis-streams
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q --strict-checksums clean package -DskipTests -Dflink.version="$FLINK_VERSION" \
        -pl "$KINESIS_MODULE" -am \
    && mkdir /jars \
    && cp "$KINESIS_MODULE"/target/flink-sql-connector-aws-kinesis-streams-*.jar /jars/ \
    && rm -f /jars/*-sources.jar /jars/*-tests.jar /jars/*-test-sources.jar \
    && mv /jars/flink-sql-connector-aws-kinesis-streams-*.jar /jars/flink-sql-connector-aws-kinesis-streams.jar

# From outside /src: in the connector's project, Maven would copy once per module
WORKDIR /tmp
RUN --mount=type=cache,target=/root/.m2 \
    for artifact in \
        org.apache.flink:flink-sql-parquet:"$FLINK_VERSION" \
        org.apache.hadoop:hadoop-client-api:"$HADOOP_VERSION" \
        org.apache.hadoop:hadoop-client-runtime:"$HADOOP_VERSION"; \
    do \
        mvn -B -q --strict-checksums dependency:copy -Dartifact="$artifact" \
            -DoutputDirectory=/jars || exit 1; \
    done

# --- Flink ---
FROM flink:${FLINK_VERSION}-java${JAVA_VERSION}
COPY --from=jars --chown=flink:flink /jars/ /opt/flink/lib/
