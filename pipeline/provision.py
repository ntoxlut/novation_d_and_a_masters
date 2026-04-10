"""
Gold layer: Join and aggregate Silver tables into the scored output schema.

Input paths (Silver layer output — read these, do not modify):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Output paths (your pipeline must create these directories):
  /data/output/gold/fact_transactions/     — 15 fields (see output_schema_spec.md §2)
  /data/output/gold/dim_accounts/          — 11 fields (see output_schema_spec.md §3)
  /data/output/gold/dim_customers/         — 9 fields  (see output_schema_spec.md §4)

Requirements:
  - Generate surrogate keys (_sk fields) that are unique, non-null, and stable
    across pipeline re-runs on the same input data. Use row_number() with a
    stable ORDER BY on the natural key, or sha2(natural_key, 256) cast to BIGINT.
  - Resolve all foreign key relationships:
      fact_transactions.account_sk  → dim_accounts.account_sk
      fact_transactions.customer_sk → dim_customers.customer_sk
      dim_accounts.customer_id      → dim_customers.customer_id
  - Rename accounts.customer_ref → dim_accounts.customer_id at this layer.
  - Derive dim_customers.age_band from dob (do not copy dob directly).
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.
  - At Stage 2, also write /data/output/dq_report.json summarising DQ outcomes.

See output_schema_spec.md for the complete field-by-field specification.
"""

import logging

from pyspark.sql import functions as F

from pipeline.utils import load_config, get_spark

from pipeline.constants import DEFAULT_DECIMAL, Cols, MISSING_SK, DIM_CUSTOMERS_SCHEMA,DIM_ACCOUNTS_SCHEMA,FACT_TRANSACTIONS_SCHEMA 

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger(__name__)


# ── Surrogate key helper ────────────────────────────────────────────────────────

def _add_surrogate_key(df, sk_col, natural_key_col):
    """Add a deterministic BIGINT surrogate key derived from the natural key.

    Takes the first 15 hex characters of sha2(natural_key, 256) and converts
    them from base-16 to a signed 64-bit integer. This avoids a global sort
    (which would pull all data to a single partition) while remaining stable
    across pipeline re-runs on the same input data.

    Collision probability for 1M UUIDs in a 60-bit space: ~10^-6 — negligible.
    """
    return df.withColumn(
        sk_col,
        F.conv(
            F.substring(F.sha2(F.col(natural_key_col), 256), 1, 15),
            16,
            10,
        ).cast("long"),
    )


# ── Age-band derivation ────────────────────────────────────────────────────────

def _age_band_col(dob_col_name="dob"):
    """Return a Column expression that maps dob → age_band string.

    Uses the pipeline run date (current_date()) as the reference point.
    Buckets: 18-25, 26-35, 36-45, 46-55, 56-65, 65+
    """
    age = F.floor(F.datediff(F.current_date(), F.col(dob_col_name)) / 365.25)
    return (
        F.when(age >= 65, "65+")
        .when(age >= 56, "56-65")
        .when(age >= 46, "46-55")
        .when(age >= 36, "36-45")
        .when(age >= 26, "26-35")
        .when(age >= 18, "18-25")
        .otherwise(None)
    )


# ── Dimension and fact builders ────────────────────────────────────────────────

def _build_dim_customers(silver_customers):
    """
    Using Spark 3.5+ syntax to reference DataFrames directly.
    """
    # Note the use of {silver_customers} inside the query
    query = f"""
        SELECT 
            conv(substring(sha2({Cols.CUSTOMER_ID}, 256), 1, 15), 16, 10) as {Cols.CUSTOMER_SK},
            {Cols.CUSTOMER_ID},
            gender,
            province,
            income_band,
            segment,
            CAST(risk_score AS INTEGER) as risk_score,
            kyc_status,
            CASE 
                WHEN floor(datediff(current_date(), {Cols.DOB}) / 365.25) >= 65 THEN '65+'
                WHEN floor(datediff(current_date(), {Cols.DOB}) / 365.25) >= 56 THEN '56-65'
                WHEN floor(datediff(current_date(), {Cols.DOB}) / 365.25) >= 46 THEN '46-55'
                WHEN floor(datediff(current_date(), {Cols.DOB}) / 365.25) >= 36 THEN '36-45'
                WHEN floor(datediff(current_date(), {Cols.DOB}) / 365.25) >= 26 THEN '26-35'
                WHEN floor(datediff(current_date(), {Cols.DOB}) / 365.25) >= 18 THEN '18-25'
                ELSE NULL 
            END as {Cols.AGE_BAND}
        FROM {{silver_customers}}
    """
    
    
    return silver_customers.sparkSession.sql(query, silver_customers=silver_customers).select(*DIM_CUSTOMERS_SCHEMA)


def _build_dim_accounts(silver_accounts):
    """
    Build dim_accounts using Spark 3.5+ parameterized SQL.
    Ensures stability, proper casting, and GAP-026 compliance.
    """
    log.info("Transforming Silver Accounts to Gold Dim Accounts")
    
    # We use double curly braces {{acc}} because this is a Python f-string
    # and Spark 3.5 expects {acc} for the parameter.
    query = f"""
        SELECT 
            -- Surrogate Key: 60-bit hash cast to Long for stability
            conv(substring(sha2({Cols.ACCOUNT_ID}, 256), 1, 15), 16, 10) as {Cols.ACCOUNT_SK},
            
            -- Natural Keys & FKs
            {Cols.ACCOUNT_ID},
            customer_ref as {Cols.CUSTOMER_ID},
            
            -- Categorical Attributes
            account_type,
            account_status,
            CAST(open_date AS DATE) as open_date,
            product_tier,
            digital_channel,
            
            -- Financial Metrics
            CAST(credit_limit AS {DEFAULT_DECIMAL.simpleString()}) as credit_limit,
            CAST(current_balance AS {DEFAULT_DECIMAL.simpleString()}) as current_balance,
            CAST(last_activity_date AS DATE) as last_activity_date
            
        FROM {{acc}}
    """
    
    # Executing using the dataframe parameter
    return silver_accounts.sparkSession.sql(
        query, 
        acc=silver_accounts
    ).select(*DIM_ACCOUNTS_SCHEMA)


def _build_fact_transactions(silver_transactions, dim_accounts, dim_customers):
    # Determine IF the column exists using Python before building the SQL
    has_subcat = "merchant_subcategory" in silver_transactions.columns
    
    # Use a simple conditional for the SQL snippet
    subcat_logic = "t.merchant_subcategory" if has_subcat else "CAST(NULL AS STRING)"

    query = f"""
        SELECT 
            conv(substring(sha2(t.{Cols.TRANSACTION_ID}, 256), 1, 15), 16, 10) as {Cols.TRANSACTION_SK},
            t.{Cols.TRANSACTION_ID},
            COALESCE(a.{Cols.ACCOUNT_SK}, {MISSING_SK}) as {Cols.ACCOUNT_SK},
            COALESCE(c.{Cols.CUSTOMER_SK}, {MISSING_SK}) as {Cols.CUSTOMER_SK},
            CAST(t.transaction_date AS DATE) as transaction_date,
            CAST(t.transaction_timestamp AS TIMESTAMP) as transaction_timestamp,
            t.transaction_type,
            t.merchant_category,
            -- Clean Python-injected logic
            {subcat_logic} as merchant_subcategory,
            CAST(t.amount AS DECIMAL(18,2)) as amount,
            'ZAR' as currency,
            t.channel,
            c.province, -- Pulling from dim_customers join
            t.{Cols.DQ_FLAG},
            t.{Cols.INGESTION_TS}
        FROM {{tx}} t
        LEFT JOIN {{acc}} a ON t.{Cols.ACCOUNT_ID} = a.{Cols.ACCOUNT_ID}
        LEFT JOIN {{cust}} c ON a.{Cols.CUSTOMER_ID} = c.{Cols.CUSTOMER_ID}
    """

    return silver_transactions.sparkSession.sql(
        query, 
        tx=silver_transactions, 
        acc=dim_accounts, 
        cust=dim_customers
    ).select(*FACT_TRANSACTIONS_SCHEMA)


# ── Entry point ────────────────────────────────────────────────────────────────

def run_provisioning():
    log.info("======== START PROVISIONING ========")
    config = load_config()
    spark = get_spark(config)

    # Output paths from your config
    silver = config["output"]["silver_path"]
    gold = config["output"]["gold_path"]

    # 1. Build and Write Dimensions (Flat for DuckDB compatibility)
    log.info("====== PROCESSING DIMS ========")
    
    # dim_customers
    silver_cust = spark.read.format("delta").load(f"{silver}/customers")
    dim_cust_df = _build_dim_customers(silver_cust)
    dim_cust_df.write.format("delta").mode("overwrite").save(f"{gold}/dim_customers")
    
    # dim_accounts
    silver_acc = spark.read.format("delta").load(f"{silver}/accounts")
    dim_acc_df = _build_dim_accounts(silver_acc)
    dim_acc_df.write.format("delta").mode("overwrite").save(f"{gold}/dim_accounts")

    dim_customers = F.broadcast(spark.read.format("delta").load(f"{gold}/dim_customers"))
    dim_accounts = F.broadcast(spark.read.format("delta").load(f"{gold}/dim_accounts"))

    log.info("====== PROCESSING FACT TRANSACTIONS ========")
    silver_tx = spark.read.format("delta").load(f"{silver}/transactions")
    
    fact_transactions = _build_fact_transactions(silver_tx, dim_accounts, dim_customers)

    (
        fact_transactions.coalesce(2)
        .sortWithinPartitions("transaction_date")
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("transaction_date")
        .save(f"{gold}/fact_transactions")
    )

    log.info("======== PROVISIONING COMPLETE ========")
