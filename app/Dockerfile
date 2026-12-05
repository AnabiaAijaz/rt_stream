# syntax=docker/dockerfile:1
# check=skip=InvalidDefaultArgInFrom
#
# Flink for the rt-stream jobs: the official image plus the jars they need in
# lib/ and the S3 filesystem plugin enabled. Built by `make flink-image`, which
# passes every version ARG (from app/Makefile). Settings that depend on TARGET
# (S3 endpoint and credentials) come from the environment at start, so one
# image serves every TARGET.

ARG FLINK_VERSION
ARG JAVA_VERSION

# --- Kinesis connector, built from flink-connector-aws at a pinned commit, and
# Paimon (with the Hadoop jars it needs) from Maven Central (checksums verified
# by Maven) ---
FROM maven:3.9-eclipse-temurin-${JAVA_VERSION} AS jars
ARG FLINK_VERSION
ARG HADOOP_VERSION
ARG PAIMON_VERSION
ARG AWS_CONNECTOR_COMMIT
ARG AWS_CONNECTOR_REPO=https://github.com/apache/flink-connector-aws.git

WORKDIR /src
RUN git init -q . \
    && git remote add origin "$AWS_CONNECTOR_REPO" \
    && git fetch -q --depth 1 origin "$AWS_CONNECTOR_COMMIT" \
    && git checkout -q FETCH_HEAD

# The table source lists metadata columns (timestamp, sequence-number,
# shard-id) but never fills them in, so a query that reads one gets no rows.
# This patch adds them to each row (upstream has the same gap).
COPY patches/ /patches/
RUN git apply /patches/*.patch

ARG KINESIS_MODULE=flink-connector-aws/flink-sql-connector-aws-kinesis-streams
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q --strict-checksums clean package -DskipTests -Dflink.version="$FLINK_VERSION" \
        -pl "$KINESIS_MODULE" -am \
    && mkdir /jars \
    && cp "$KINESIS_MODULE"/target/flink-sql-connector-aws-kinesis-streams-*.jar /jars/ \
    && rm -f /jars/*-sources.jar /jars/*-tests.jar /jars/*-test-sources.jar \
    && mv /jars/flink-sql-connector-aws-kinesis-streams-*.jar /jars/flink-sql-connector-aws-kinesis-streams.jar

# From outside /src: in the connector's project, Maven would copy once per module.
# Paimon's jar is built per Flink minor version (paimon-flink-2.2 for 2.2.x).
# It writes to S3 through Flink's own filesystem (the plugin below), so it
# needs no S3 settings of its own.
WORKDIR /tmp
RUN --mount=type=cache,target=/root/.m2 \
    for artifact in \
        org.apache.paimon:paimon-flink-"${FLINK_VERSION%.*}":"$PAIMON_VERSION" \
        org.apache.hadoop:hadoop-client-api:"$HADOOP_VERSION" \
        org.apache.hadoop:hadoop-client-runtime:"$HADOOP_VERSION"; \
    do \
        mvn -B -q --strict-checksums dependency:copy -Dartifact="$artifact" \
            -DoutputDirectory=/jars || exit 1; \
    done

# --- Flink, with the jars and the S3 filesystem plugin ---
FROM flink:${FLINK_VERSION}-java${JAVA_VERSION}
COPY --from=jars --chown=flink:flink /jars/ /opt/flink/lib/
RUN mkdir /opt/flink/plugins/s3-fs-hadoop \
    && ln -s /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/
