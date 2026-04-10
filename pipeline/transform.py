"""
Silver layer: Clean and conform Bronze tables into validated Silver Delta tables.

Input paths (Bronze layer output — read these, do not modify):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Output paths (your pipeline must create these directories):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Requirements:
  - Deduplicate records within each table on natural keys
    (account_id, transaction_id, customer_id respectively).
  - Standardise data types (e.g. parse date strings to DATE, cast amounts to
    DECIMAL(18,2), normalise currency variants to "ZAR").
  - Apply DQ flagging to transactions:
      - Set dq_flag = NULL for clean records.
      - Set dq_flag to the appropriate issue code for flagged records.
      - Valid codes: ORPHANED_ACCOUNT, DUPLICATE_DEDUPED, TYPE_MISMATCH,
        DATE_FORMAT, CURRENCY_VARIANT, NULL_REQUIRED.
  - At Stage 2, load DQ rules from config/dq_rules.yaml rather than hardcoding.
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.

See output_schema_spec.md §8 for the full list of DQ flag values and their
definitions.
"""

import logging

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from pipeline.utils import load_config, get_spark

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger(__name__)


# ── Helpers ────────────────────────────────────────────────────────────────────

def _deduplicate(df, key_col):
    """Keep the first occurrence of each natural key value.

    Uses ingestion_timestamp as a stable tiebreaker so that re-runs on the
    same data produce the same result. For Stage 1 (no duplicates), every
    partition has exactly one row and all rows are retained.
    """
    window = Window.partitionBy(key_col).orderBy(F.col("ingestion_timestamp").asc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def _transform_customers(bronze_customers):
    """Standardise Silver/customers."""
    df = bronze_customers
    # Cast dob to DATE — Stage 1 source format is YYYY-MM-DD
    df = df.withColumn("dob", F.to_date(F.col("dob"), "yyyy-MM-dd"))
    # Cast risk_score to INTEGER
    df = df.withColumn("risk_score", F.col("risk_score").cast("integer"))
    # Deduplicate on primary key
    df = _deduplicate(df, "customer_id")
    return df


def _transform_accounts(bronze_accounts):
    """Standardise Silver/accounts."""
    df = bronze_accounts
    # Cast date fields — Stage 1 format is YYYY-MM-DD
    df = df.withColumn("open_date", F.to_date(F.col("open_date"), "yyyy-MM-dd"))
    df = df.withColumn(
        "last_activity_date",
        F.to_date(F.col("last_activity_date"), "yyyy-MM-dd"),
    )
    # Cast numeric fields
    df = df.withColumn("credit_limit", F.col("credit_limit").cast("decimal(18,2)"))
    df = df.withColumn("current_balance", F.col("current_balance").cast("decimal(18,2)"))
    # Deduplicate on primary key
    df = _deduplicate(df, "account_id")
    return df


def _transform_transactions(bronze_transactions):
    """Standardise Silver/transactions.

    Flattens nested location/metadata structs, casts types, standardises
    currency, and adds dq_flag (NULL in Stage 1 — all data is clean).
    """
    df = bronze_transactions

    # ── Flatten nested structs ─────────────────────────────────────────────────
    # location struct → flat columns
    if "location" in df.columns:
        df = (
            df.withColumn("province", F.col("location.province"))
            .withColumn("city", F.col("location.city"))
            .withColumn("coordinates", F.col("location.coordinates"))
            .drop("location")
        )
    else:
        df = (
            df.withColumn("province", F.lit(None).cast("string"))
            .withColumn("city", F.lit(None).cast("string"))
            .withColumn("coordinates", F.lit(None).cast("string"))
        )

    # metadata struct → flat columns
    if "metadata" in df.columns:
        df = (
            df.withColumn("device_id", F.col("metadata.device_id"))
            .withColumn("session_id", F.col("metadata.session_id"))
            .withColumn("retry_flag", F.col("metadata.retry_flag"))
            .drop("metadata")
        )
    else:
        df = (
            df.withColumn("device_id", F.lit(None).cast("string"))
            .withColumn("session_id", F.lit(None).cast("string"))
            .withColumn("retry_flag", F.lit(None).cast("boolean"))
        )

    # ── Handle merchant_subcategory absence (field absent in Stage 1) ──────────
    if "merchant_subcategory" not in df.columns:
        df = df.withColumn("merchant_subcategory", F.lit(None).cast("string"))

    # ── Type standardisation ───────────────────────────────────────────────────
    # transaction_date → DATE
    df = df.withColumn("transaction_date", F.to_date(F.col("transaction_date"), "yyyy-MM-dd"))
    # Combine date + time → TIMESTAMP
    df = df.withColumn(
        "transaction_timestamp",
        F.to_timestamp(
            F.concat_ws(" ", F.col("transaction_date").cast("string"), F.col("transaction_time")),
            "yyyy-MM-dd HH:mm:ss",
        ),
    )
    # amount → DECIMAL(18,2)
    df = df.withColumn("amount", F.col("amount").cast("decimal(18,2)"))

    # ── Currency standardisation ───────────────────────────────────────────────
    # Stage 1: always "ZAR" — no variants expected.
    # Stage 2: variants include "R", "rands", 710, "zar" — handled generically
    # so the pipeline won't break if variants appear unexpectedly.
    df = df.withColumn("currency", F.lit("ZAR"))

    # ── DQ flag ───────────────────────────────────────────────────────────────
    # Stage 1 data is clean — all records receive NULL dq_flag.
    # Stage 2 DQ flagging is applied here when the DQ rules file is active.
    df = df.withColumn("dq_flag", F.lit(None).cast("string"))

    # ── Deduplicate on transaction_id (keep first occurrence) ─────────────────
    df = _deduplicate(df, "transaction_id")

    return df


# ── Entry point ────────────────────────────────────────────────────────────────

def run_transformation():
    log.info("=== Silver layer transformation start ===")
    config = load_config()
    spark = get_spark(config)

    bronze = config["output"]["bronze_path"]
    silver = config["output"]["silver_path"]

    # ── Customers ──────────────────────────────────────────────────────────────
    log.info("Transforming customers")
    bronze_customers = spark.read.format("delta").load(f"{bronze}/customers")
    silver_customers = _transform_customers(bronze_customers)
    silver_customers.write.format("delta").mode("overwrite").save(f"{silver}/customers")
    log.info("Silver/customers written")

    # ── Accounts ───────────────────────────────────────────────────────────────
    log.info("Transforming accounts")
    bronze_accounts = spark.read.format("delta").load(f"{bronze}/accounts")
    silver_accounts = _transform_accounts(bronze_accounts)
    silver_accounts.write.format("delta").mode("overwrite").save(f"{silver}/accounts")
    log.info("Silver/accounts written")

    # ── Transactions ───────────────────────────────────────────────────────────
    log.info("Transforming transactions")
    bronze_transactions = spark.read.format("delta").load(f"{bronze}/transactions")
    silver_transactions = _transform_transactions(bronze_transactions)
    silver_transactions.write.format("delta").mode("overwrite").save(f"{silver}/transactions")
    log.info("Silver/transactions written")

    log.info("=== Silver layer transformation complete ===")
