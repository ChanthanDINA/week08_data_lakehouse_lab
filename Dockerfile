# Pinned to Debian 12 (bookworm): Debian 13 (trixie), the current default for
# python:3.11-slim, no longer ships OpenJDK 17, which Spark 3.5 requires.
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive
# Architecture-neutral path (symlinked below) so the image builds on both
# Intel/AMD (amd64) and Apple Silicon / ARM (arm64) laptops.
ENV JAVA_HOME=/usr/lib/jvm/java-17
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless bash procps curl \
    && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17 \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.6

WORKDIR /workspace
CMD ["bash", "-lc", "sleep infinity"]
