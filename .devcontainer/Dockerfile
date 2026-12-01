FROM python:3.12-slim-bookworm

# Spark 4.x needs Java 17.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless git procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
