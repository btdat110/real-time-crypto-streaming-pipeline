# Spark runs in local mode inside this one container: a single JVM with one
# task slot per core. Three trading pairs do not need a cluster, and local mode
# uses the same Structured Streaming engine, checkpoints and state stores.
FROM python:3.11.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# procps: Spark's launcher scripts call `ps`.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    # The JDK path contains the CPU architecture (amd64/arm64); a fixed symlink
    # keeps JAVA_HOME the same on both.
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

COPY requirements.txt jars.sha256 /tmp/
RUN pip install -r /tmp/requirements.txt \
    && JARS_DIR="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && grep -v '^#' /tmp/jars.sha256 | grep . | while read -r sha path; do \
         file="$JARS_DIR/$(basename "$path")"; \
         # Maven Central rate-limits shared CI runner IPs (HTTP 429); --retry
         # retries 429 and 5xx, honouring Retry-After.
         curl -fsSL --retry 6 --retry-delay 10 --retry-connrefused \
           "https://repo1.maven.org/maven2/$path" -o "$file"; \
         echo "$sha  $file" | sha256sum -c - || exit 1; \
       done

RUN useradd --create-home --uid 10001 spark \
    && mkdir -p /opt/spark/checkpoints \
    && chown spark:spark /opt/spark/checkpoints

WORKDIR /app
COPY --chown=spark:spark . /app/spark
USER spark

# 4040 = Spark UI (jobs, streaming query statistics).
EXPOSE 4040

# Healthy while streaming queries keep reporting progress (see listener).
HEALTHCHECK --interval=20s --timeout=5s --start-period=90s --retries=3 \
    CMD python -c "import os,sys,time; p=os.environ.get('HEARTBEAT_FILE','/tmp/spark-heartbeat'); sys.exit(0 if os.path.exists(p) and time.time()-os.path.getmtime(p) < 120 else 1)"

ENTRYPOINT ["python", "-m", "spark.jobs.streaming_job"]
