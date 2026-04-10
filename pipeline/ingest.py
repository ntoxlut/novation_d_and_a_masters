"""
Bronze layer: Ingest raw source data into Delta Parquet tables.

Input paths (read-only mounts — do not write here):
  /data/input/accounts.csv
  /data/input/transactions.jsonl
  /data/input/customers.csv

Output paths (your pipeline must create these directories):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Requirements:
  - Preserve source data as-is; do not transform at this layer.
  - Add an `ingestion_timestamp` column (TIMESTAMP) recording when each
    record entered the Bronze layer. Use a consistent timestamp for the
    entire ingestion run (not per-row).
  - Write each table as a Delta Parquet table (not plain Parquet).
  - Read paths from config/pipeline_config.yaml — do not hardcode paths.
  - All paths are absolute inside the container (e.g. /data/input/accounts.csv).

Spark configuration tip:
  Run Spark in local[2] mode to stay within the 2-vCPU resource constraint.
  Configure Delta Lake using the builder pattern shown in the base image docs.
"""

import logging
import traceback
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pipeline.utils import load_config, get_spark

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger(__name__)


def ingest_table(spark, format_type, input_path, output_path, ingestion_ts, table_name, **options):
    """Generic ingestion function for a single table."""
    log.info(f"Reading {table_name} from {input_path}")
    try:
        reader = spark.read.format(format_type).options(**options)
        df = reader.load(input_path).withColumn("ingestion_timestamp", ingestion_ts)
        log.info(f"Writing {table_name} to {output_path}")
        df.write.format("delta").mode("overwrite").save(output_path)
    except Exception as e:
        log.error(f"Error ingesting {table_name}: {e}")
        log.error(traceback.format_exc())
        raise
  


def run_ingestion():
    log.info("=== Bronze layer ingestion start ===")
    config = load_config()
    spark = get_spark(config)

    # Single consistent timestamp for the whole ingestion run
    ingestion_ts = F.lit(datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")).cast("timestamp")
    inp = config["input"]
    bronze = config["output"]["bronze_path"]

    # Ingest Customers
    ingest_table(spark, "csv", inp["customers_path"], f"{bronze}/customers", ingestion_ts, "customers", header="true", escape='"')

    # Ingest Accounts
    ingest_table(spark, "csv", inp["accounts_path"], f"{bronze}/accounts", ingestion_ts, "accounts", header="true", escape='"')

    # Ingest Transactions
    ingest_table(spark, "json", inp["transactions_path"], f"{bronze}/transactions", ingestion_ts, "transactions", multiline="false")

    log.info("=== Bronze layer ingestion complete ===")
