from pyspark.sql.types import (
    StructType, StructField, StringType, 
    IntegerType, LongType, DecimalType, TimestampType, DateType
)

# ─── Natural Keys & Surrogate Keys ──────────────────────────────────────────
class Cols:
    # Natural Keys
    CUSTOMER_ID = "customer_id"
    ACCOUNT_ID = "account_id"
    TRANSACTION_ID = "transaction_id"
    
    # Surrogate Keys
    CUSTOMER_SK = "customer_sk"
    ACCOUNT_SK = "account_sk"
    TRANSACTION_SK = "transaction_sk"
    
    # Common Metadata
    INGESTION_TS = "ingestion_timestamp"
    DQ_FLAG = "dq_flag"
    
    # Age-specific
    DOB = "dob"
    AGE_BAND = "age_band"

# ─── Default Values ──────────────────────────────────────────────────────────
MISSING_SK = -1
DEFAULT_DECIMAL = DecimalType(18, 2)

# ─── Gold Layer Schema Definitions ──────────────────────────────────────────
# This ensures that your .select() calls always return the correct order/type
DIM_CUSTOMERS_SCHEMA = [
    Cols.CUSTOMER_SK, Cols.CUSTOMER_ID, "gender", "province", 
    "income_band", "segment", "risk_score", "kyc_status", Cols.AGE_BAND
]

DIM_ACCOUNTS_SCHEMA = [
    Cols.ACCOUNT_SK, Cols.ACCOUNT_ID, Cols.CUSTOMER_ID, "account_type", 
    "account_status", "open_date", "product_tier", "digital_channel", 
    "credit_limit", "current_balance", "last_activity_date"
]

FACT_TRANSACTIONS_SCHEMA = [
    Cols.TRANSACTION_SK, Cols.TRANSACTION_ID, Cols.ACCOUNT_SK, Cols.CUSTOMER_SK,
    "transaction_date", "transaction_timestamp", "transaction_type",
    "merchant_category", "merchant_subcategory", "amount", "currency",
    "channel", "province", Cols.DQ_FLAG, Cols.INGESTION_TS
]