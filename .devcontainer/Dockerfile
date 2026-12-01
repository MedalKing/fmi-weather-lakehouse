FROM python:3.14-slim-trixie

# Spark 4.2 runs on Java 17/21/25; use the latest LTS (25).
COPY --from=eclipse-temurin:25-jre /opt/java/openjdk /opt/java/openjdk

RUN apt-get update \
    && apt-get install -y --no-install-recommends git procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PIP_DISABLE_PIP_VERSION_CHECK=1
