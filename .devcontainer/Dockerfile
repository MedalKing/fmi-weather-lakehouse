FROM python:3.14-slim-trixie

# Spark 4.2 runs on Java 17/21/25; use the latest LTS (25).
COPY --from=eclipse-temurin:25-jre /opt/java/openjdk /opt/java/openjdk

RUN apt-get update \
    && apt-get install -y --no-install-recommends git procps \
    && rm -rf /var/lib/apt/lists/*

# Non-root user so files written to the bind-mounted workspace are not root-owned.
# The dev containers CLI remaps its UID/GID to the host user's.
ARG USERNAME=vscode
RUN useradd --create-home --shell /bin/bash --uid 1000 "$USERNAME" \
    && python -m venv /opt/venv \
    && chown -R "$USERNAME:$USERNAME" /opt/venv

ENV JAVA_HOME=/opt/java/openjdk \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:/opt/java/openjdk/bin:$PATH \
    PIP_DISABLE_PIP_VERSION_CHECK=1

USER $USERNAME
