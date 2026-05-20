# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver Layer — Cleanse & Conform
# MAGIC **Medallion Finance Pipeline**
# MAGIC
# MAGIC This notebook transforms Bronze data into Silver:
# MAGIC - Data type casting and standardization
# MAGIC - Null handling and business rule validation
# MAGIC - Deduplication
# MAGIC - Delta MERGE for incremental upserts
# MAGIC - Automated data quality checks before promoting to Silver

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

DATABASE      = "medallion_finance"
BRONZE_PATH   = "/FileStore/medallion_finance/bronze"
SILVER_PATH   = "/FileStore/medallion_finance/silver"

# COMMAND ----------
# MAGIC %md ## 1. Silver Clients

# COMMAND ----------
# MAGIC %md ### 1.1 Read and Cleanse

# COMMAND ----------

bronze_clients = spark.read.format("delta").load(f"{BRONZE_PATH}/clients")

silver_clients = (
    bronze_clients

    # ── Type casting ──────────────────────────────────────────────────────────
    .withColumn("birth_date",     F.to_date("birth_date"))
    .withColumn("created_at",     F.to_timestamp("created_at"))
    .withColumn("monthly_income", F.col("monthly_income").cast(DoubleType()))
    .withColumn("credit_score",   F.col("credit_score").cast(IntegerType()))
    .withColumn("is_active",      F.col("is_active").cast(BooleanType()))

    # ── Null handling ─────────────────────────────────────────────────────────
    .withColumn("gender",
        F.when(F.col("gender").isin(['M', 'F']), F.col("gender"))
         .otherwise(F.lit("NI")))  # NI = Not Informed

    .withColumn("email",
        F.when(F.col("email").contains("@"), F.lower(F.col("email")))
         .otherwise(None))

    # ── Business rules ────────────────────────────────────────────────────────
    .withColumn("credit_score",
        F.when((F.col("credit_score") >= 300) & (F.col("credit_score") <= 1000),
               F.col("credit_score"))
         .otherwise(None))

    .withColumn("monthly_income",
        F.when(F.col("monthly_income") > 0, F.col("monthly_income"))
         .otherwise(None))

    # ── Derived columns ───────────────────────────────────────────────────────
    .withColumn("age",
        F.floor(F.months_between(F.current_date(), F.col("birth_date")) / 12))

    .withColumn("credit_tier",
        F.when(F.col("credit_score") >= 800, "EXCELENTE")
         .when(F.col("credit_score") >= 700, "BOM")
         .when(F.col("credit_score") >= 600, "REGULAR")
         .when(F.col("credit_score") >= 500, "RUIM")
         .otherwise("MUITO_RUIM"))

    .withColumn("income_tier",
        F.when(F.col("monthly_income") >= 20000, "ALTA")
         .when(F.col("monthly_income") >= 8000,  "MEDIA_ALTA")
         .when(F.col("monthly_income") >= 3000,  "MEDIA")
         .otherwise("BAIXA"))

    # ── Silver metadata ───────────────────────────────────────────────────────
    .withColumn("_silver_ts",      F.current_timestamp())
    .withColumn("_silver_version", F.lit(1))

    # ── Select final columns ──────────────────────────────────────────────────
    .select(
        "client_id", "name", "cpf", "email", "phone",
        "birth_date", "age", "gender", "state", "city",
        "segment", "credit_score", "credit_tier",
        "monthly_income", "income_tier",
        "created_at", "is_active",
        "_silver_ts", "_silver_version",
        "_ingestion_date"
    )
)

# COMMAND ----------
# MAGIC %md ### 1.2 Data Quality Checks — Clients

# COMMAND ----------

def run_quality_checks(df, table_name: str) -> bool:
    """Run automated data quality checks. Returns True if all pass."""
    checks = {}
    total  = df.count()

    # Check 1: No duplicate PKs
    dedup = df.select("client_id").distinct().count()
    checks["no_duplicate_client_id"] = (dedup == total)

    # Check 2: CPF not null
    null_cpf = df.filter(F.col("cpf").isNull()).count()
    checks["cpf_not_null"] = (null_cpf == 0)

    # Check 3: Age between 18 and 110
    invalid_age = df.filter((F.col("age") < 18) | (F.col("age") > 110)).count()
    checks["valid_age"] = (invalid_age == 0)

    # Check 4: Gender standardized
    invalid_gender = df.filter(~F.col("gender").isin(['M', 'F', 'NI'])).count()
    checks["gender_standardized"] = (invalid_gender == 0)

    # Check 5: Credit score in range or null
    invalid_score = df.filter(
        F.col("credit_score").isNotNull() &
        ((F.col("credit_score") < 300) | (F.col("credit_score") > 1000))
    ).count()
    checks["valid_credit_score"] = (invalid_score == 0)

    # Report
    print(f"\n{'='*50}")
    print(f"DATA QUALITY CHECKS — {table_name}")
    print(f"Total rows: {total:,}")
    print(f"{'='*50}")
    all_passed = True
    for check, passed in checks.items():
        status = "✅ PASS" if passed else "❌ FAIL"
        print(f"  {status}  {check}")
        if not passed:
            all_passed = False

    if not all_passed:
        raise Exception(f"Data quality checks FAILED for {table_name}. Pipeline stopped.")

    print(f"\n✅ All quality checks passed for {table_name}")
    return True

run_quality_checks(silver_clients, "silver_clients")

# COMMAND ----------
# MAGIC %md ### 1.3 Write Silver Clients (Delta MERGE)

# COMMAND ----------

silver_clients_path = f"{SILVER_PATH}/clients"

if DeltaTable.isDeltaTable(spark, silver_clients_path):
    # Incremental MERGE — upsert on client_id
    delta_table = DeltaTable.forPath(spark, silver_clients_path)
    (
        delta_table.alias("target")
        .merge(
            silver_clients.alias("source"),
            "target.client_id = source.client_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print("✅ silver_clients MERGE complete")
else:
    # First load — full write
    (
        silver_clients.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("_ingestion_date")
        .save(silver_clients_path)
    )
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DATABASE}.silver_clients
        USING DELTA LOCATION '{silver_clients_path}'
    """)
    print("✅ silver_clients initial load complete")

# COMMAND ----------
# MAGIC %md ## 2. Silver Accounts

# COMMAND ----------

bronze_accounts = spark.read.format("delta").load(f"{BRONZE_PATH}/accounts")

# Deduplication by account_id — keep latest record
silver_accounts = (
    bronze_accounts
    .withColumn("_row_num",
        F.row_number().over(
            __import__('pyspark.sql.window', fromlist=['Window'])
            .Window.partitionBy("account_id")
            .orderBy(F.col("created_at").desc())
        )
    )
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")

    # Type casting
    .withColumn("balance",       F.col("balance").cast(DoubleType()))
    .withColumn("limit_credit",  F.col("limit_credit").cast(DoubleType()))
    .withColumn("opened_at",     F.to_timestamp("opened_at"))
    .withColumn("closed_at",     F.to_timestamp("closed_at"))

    # Business rules
    .withColumn("balance",
        F.when(F.col("status") == "BLOQUEADA",
               F.col("balance"))  # blocked accounts keep balance
         .otherwise(F.col("balance")))

    # Derived
    .withColumn("days_since_opened",
        F.datediff(F.current_date(), F.col("opened_at").cast("date")))

    .withColumn("is_overdrawn",
        F.when(F.col("balance") < 0, True).otherwise(False))

    .withColumn("_silver_ts",      F.current_timestamp())
    .withColumn("_silver_version", F.lit(1))

    .select(
        "account_id", "client_id", "account_number", "agency",
        "account_type", "status", "balance", "limit_credit",
        "opened_at", "closed_at", "days_since_opened", "is_overdrawn",
        "_silver_ts", "_silver_version", "_ingestion_date"
    )
)

dedup_count = bronze_accounts.count() - silver_accounts.count()
print(f"Duplicates removed: {dedup_count}")
print(f"Silver accounts: {silver_accounts.count():,}")

silver_accounts_path = f"{SILVER_PATH}/accounts"
(
    silver_accounts.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_accounts_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.silver_accounts
    USING DELTA LOCATION '{silver_accounts_path}'
""")
print("✅ silver_accounts written")

# COMMAND ----------
# MAGIC %md ## 3. Silver Transactions

# COMMAND ----------

bronze_tx = spark.read.format("delta").load(f"{BRONZE_PATH}/transactions")

silver_tx = (
    bronze_tx

    # Type casting
    .withColumn("amount",           F.col("amount").cast(DoubleType()))
    .withColumn("transaction_date", F.to_timestamp("transaction_date"))
    .withColumn("processing_date",  F.to_timestamp("processing_date"))
    .withColumn("is_fraud_flag",    F.col("is_fraud_flag").cast(BooleanType()))

    # Business rules
    # PIX limit: R$20k per transaction
    .withColumn("amount_validated",
        F.when(
            (F.col("transaction_type") == "PIX") & (F.col("amount") > 20000),
            F.lit(None)  # flag as invalid
        ).otherwise(F.col("amount")))

    .withColumn("amount_rule_violated",
        F.when(
            (F.col("transaction_type") == "PIX") & (F.col("amount") > 20000),
            True
        ).otherwise(False))

    # Derived
    .withColumn("tx_date",        F.to_date("transaction_date"))
    .withColumn("tx_hour",        F.hour("transaction_date"))
    .withColumn("tx_weekday",     F.dayofweek("transaction_date"))
    .withColumn("tx_month",       F.month("transaction_date"))
    .withColumn("tx_year",        F.year("transaction_date"))

    .withColumn("is_weekend",
        F.when(F.col("tx_weekday").isin([1, 7]), True).otherwise(False))

    .withColumn("is_high_value",
        F.when(F.col("amount") >= 10000, True).otherwise(False))

    .withColumn("processing_delay_hours",
        F.round(
            (F.unix_timestamp("processing_date") - F.unix_timestamp("transaction_date"))
            / 3600, 2
        ))

    .withColumn("_silver_ts",      F.current_timestamp())
    .withColumn("_silver_version", F.lit(1))

    .select(
        "transaction_id", "account_id", "destination_account",
        "transaction_type", "amount", "amount_validated",
        "amount_rule_violated", "currency", "status",
        "description", "channel", "merchant_category",
        "transaction_date", "tx_date", "tx_hour", "tx_weekday",
        "tx_month", "tx_year", "is_weekend", "is_high_value",
        "processing_date", "processing_delay_hours",
        "is_fraud_flag", "ip_address", "device_id",
        "_silver_ts", "_silver_version", "tx_year_month", "_ingestion_date"
    )
)

print(f"Silver transactions: {silver_tx.count():,}")
fraud_count = silver_tx.filter(F.col("is_fraud_flag")).count()
print(f"Fraud flagged: {fraud_count:,}")

silver_tx_path = f"{SILVER_PATH}/transactions"
(
    silver_tx.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("tx_year_month")
    .save(silver_tx_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.silver_transactions
    USING DELTA LOCATION '{silver_tx_path}'
""")
print("✅ silver_transactions written")

# COMMAND ----------
# MAGIC %md ## 4. Silver Summary

# COMMAND ----------

print("\n" + "="*50)
print("SILVER LAYER — SUMMARY")
print("="*50)
for t in ["silver_clients", "silver_accounts", "silver_transactions"]:
    count = spark.sql(f"SELECT COUNT(*) as n FROM {DATABASE}.{t}").collect()[0]['n']
    print(f"  {t}: {count:,} rows")

print("\n✅ Silver layer complete!")
print("Next step: Gold Layer →")
