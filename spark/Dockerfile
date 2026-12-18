# Spark runs in local mode inside this one container: a single JVM with one
# task slot per core. Three trading pairs do not need a cluster, and local mode
# uses the same Structured Streaming engine, checkpoints and state stores.

# Jars already downloaded by scripts/fetch_spark_jars.sh. Empty by default, so
# a plain `docker build ./spark` downloads everything; Compose and CI replace
# this stage with spark/jar-cache through a named build context.
FROM scratch AS jars

FROM python:3.11.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # PySpark is a 318 MB download; the 15 s default read timeout is too
    # short on a slow connection.
    PIP_DEFAULT_TIMEOUT=120

# procps: Spark's launcher scripts call `ps`.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    # The JDK path contains the CPU architecture (amd64/arm64); a fixed symlink
    # keeps JAVA_HOME the same on both.
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

# Separate layers: changing the jar list does not re-download PySpark.
COPY requirements.txt /tmp/
RUN pip install -r /tmp/requirements.txt

COPY jars.sha256 /tmp/
RUN --mount=type=bind,from=jars,target=/tmp/jar-cache \
    JARS_DIR="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && grep -v '^#' /tmp/jars.sha256 | grep . | while read -r sha path; do \
         name="$(basename "$path")"; \
         file="$JARS_DIR/$name"; \
         if [ -f "/tmp/jar-cache/$name" ] \
            && echo "$sha  /tmp/jar-cache/$name" | sha256sum -c --status -; then \
           cp "/tmp/jar-cache/$name" "$file"; \
         else \
           # Maven Central rate-limits shared CI runner IPs; fall back to
           # Google's mirror of it. The checksum below verifies either source.
           curl -fsSL --retry 6 --retry-delay 10 --retry-connrefused \
             "https://repo1.maven.org/maven2/$path" -o "$file" \
           || curl -fsSL --retry 6 --retry-delay 10 --retry-connrefused \
             "https://maven-central.storage-download.googleapis.com/maven2/$path" -o "$file"; \
         fi; \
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
