"""
Shared utilities: config loading and SparkSession factory.
"""

import os
import pyspark  # imported early so we can resolve SPARK_HOME before JVM starts

# The base image sets SPARK_HOME=/usr/local/lib/python3.11/dist-packages/pyspark
# but pip installs to site-packages. PySpark uses SPARK_HOME to locate spark-submit,
# so we override it with the actual install location before any SparkContext is created.
os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)

# Spark's Utils.findLocalInetAddress() reads SPARK_LOCAL_IP *before* calling
# InetAddress.getLocalHost(). With --network=none the container hostname cannot
# be resolved via DNS, causing an ExceptionInInitializerError. Setting this env
# var makes Spark call InetAddress.getByName("127.0.0.1") instead — no DNS needed.
# Also set via ENV in the Dockerfile so the JVM subprocess inherits it.
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

import yaml
from pyspark.sql import SparkSession


# ── Delta JAR resolution ───────────────────────────────────────────────────────
# configure_spark_with_delta_pip() sets spark.jars.packages which triggers an
# Ivy/Maven download at runtime.  The scoring container runs with --network=none
# and --read-only, so both downloading and cache-writing fail.  Instead we
# reference the JARs that were baked into the image during the Docker build.

_DELTA_JARS_DIR = "/opt/delta-jars"


def _delta_jars() -> str:
    """Return comma-separated absolute paths to the pre-downloaded delta JARs.

    Falls back to an empty string if the directory doesn't exist (e.g. local
    development outside Docker).
    """
    if not os.path.isdir(_DELTA_JARS_DIR):
        return ""
    return ",".join(
        os.path.join(_DELTA_JARS_DIR, f)
        for f in sorted(os.listdir(_DELTA_JARS_DIR))
        if f.endswith(".jar")
    )


def load_config():
    """Load pipeline config from the path set by PIPELINE_CONFIG env var,
    falling back to /data/config/pipeline_config.yaml."""
    config_path = os.environ.get("PIPELINE_CONFIG", "/data/config/pipeline_config.yaml")
    with open(config_path) as fh:
        return yaml.safe_load(fh)


def get_spark(config=None):
    if config is None:
        config = load_config()

    spark_cfg = config.get("spark", {})
    master = spark_cfg.get("master", "local[2]")
    app_name = spark_cfg.get("app_name", "nedbank-de-pipeline")

    builder = (
        SparkSession.builder
        .master(master)
        .appName(app_name)
        .config("spark.jars", _delta_jars())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.parquet.compression.codec", "gzip")
        
        # ── PERFORMANCE TUNING FOR MILLIONS OF ROWS ───────────────────────────
        
        # Match partitions to available cores (2 vCPUs). 
        # Reducing this minimizes the "scheduling overhead" of starting too many tasks.
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        
        # shuffle-sort join, which is the slowest part of any pipeline.
        .config("spark.sql.autoBroadcastJoinThreshold", "104857600") # 100MB
        
        # about merging small partitions to keep I/O efficient.
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "134217728") # 128MB
        
        # Protect against OOM during high-volume hashing
        .config("spark.memory.fraction", "0.8")
        .config("spark.memory.storageFraction", "0.2") # Give more RAM to execution, less to caching
        
        # ──────────────────────────────────────────────────────────────────────
        
        .config("spark.driver.maxResultSize", "512m")
    )

    return builder.getOrCreate()
