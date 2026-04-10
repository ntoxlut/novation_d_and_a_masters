FROM nedbank-de-challenge/base:1.0

# Install any additional Python dependencies you need beyond the base image.
# Leave requirements.txt empty if the base packages are sufficient.
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ── Pre-download Delta Lake JARs ──────────────────────────────────────────────
# configure_spark_with_delta_pip() uses spark.jars.packages which triggers an
# Ivy/Maven download at runtime. The scoring container runs with --network=none
# and --read-only, so Ivy cannot reach Maven Central or write its cache.
# We download the two required JARs at BUILD time (internet is available) and
# reference them via spark.jars at runtime — no network or write access needed.
RUN mkdir -p /opt/delta-jars && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.1.0/delta-spark_2.12-3.1.0.jar" \
      -o /opt/delta-jars/delta-spark_2.12-3.1.0.jar && \
    curl -fsSL \
      "https://repo1.maven.org/maven2/io/delta/delta-storage/3.1.0/delta-storage-3.1.0.jar" \
      -o /opt/delta-jars/delta-storage-3.1.0.jar

# Copy pipeline code and configuration into the image.
# Do NOT copy data files or output directories — these are injected at runtime
# via Docker volume mounts by the scoring system.
COPY pipeline/ pipeline/
COPY config/ config/

# SPARK_LOCAL_IP — read by Spark's Utils.findLocalInetAddress() BEFORE it
# calls InetAddress.getLocalHost(). Prevents the ExceptionInInitializerError
# that occurs when the container runs with --network=none and the auto-generated
# Docker hostname cannot be resolved via DNS.
ENV SPARK_LOCAL_IP=127.0.0.1

# JAVA_TOOL_OPTIONS — force IPv4 to avoid Inet6AddressImpl failures in Log4j2
# hostname detection (non-fatal warning, but cleaner logs).
ENV JAVA_TOOL_OPTIONS="-Djava.net.preferIPv4Stack=true"

# Entry point — must run the complete pipeline end-to-end without interactive input.
# The scoring system uses this CMD directly; do not require TTY or stdin.
CMD ["python", "pipeline/run_all.py"]
