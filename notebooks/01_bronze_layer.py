# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 Bronze Layer — Raw Ingestion
# MAGIC **Medallion Finance Pipeline**
# MAGIC
# MAGIC This notebook ingests raw financial data into the Bronze layer.
# MAGIC - No transformations applied
# MAGIC - Data stored exactly as received
# MAGIC - Delta Lake format with ingestion metadata
# MAGIC - Partitioned by ingestion date for efficient reprocessing

# COMMAND ----------
# MAGIC %md ## Setup

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime

# Config
DATABASE     = "medallion_finance"
BRONZE_PATH  = "/FileStore/medallion_finance/bronze"
RAW_PATH     = "/FileStore/medallion_finance/raw"
INGESTION_TS = datetime.now().isoformat()

# Create database
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
print(f"Database '{DATABASE}' ready.")
print(f"Ingestion timestamp: {INGESTION_TS}")

# COMMAND ----------
# MAGIC %md ## 1. Ingest Clients

# COMMAND ----------

clients_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{RAW_PATH}/clients.csv")
    .withColumn("_ingestion_ts",   F.lit(INGESTION_TS).cast(TimestampType()))
    .withColumn("_ingestion_date", F.current_date())
    .withColumn("_source_file",    F.lit("clients.csv"))
    .withColumn("_source_system",  F.lit("CRM"))
)

print(f"Clients raw count: {clients_raw.count()}")
clients_raw.printSchema()

# COMMAND ----------

(
    clients_raw.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("_ingestion_date")
    .save(f"{BRONZE_PATH}/clients")
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.bronze_clients
    USING DELTA LOCATION '{BRONZE_PATH}/clients'
""")
print("✅ bronze_clients written successfully")

# COMMAND ----------
# MAGIC %md ## 2. Ingest Accounts

# COMMAND ----------

accounts_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{RAW_PATH}/accounts.csv")
    .withColumn("_ingestion_ts",   F.lit(INGESTION_TS).cast(TimestampType()))
    .withColumn("_ingestion_date", F.current_date())
    .withColumn("_source_file",    F.lit("accounts.csv"))
    .withColumn("_source_system",  F.lit("CORE_BANKING"))
)

print(f"Accounts raw count: {accounts_raw.count()}")

(
    accounts_raw.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("_ingestion_date")
    .save(f"{BRONZE_PATH}/accounts")
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.bronze_accounts
    USING DELTA LOCATION '{BRONZE_PATH}/accounts'
""")
print("✅ bronze_accounts written successfully")

# COMMAND ----------
# MAGIC %md ## 3. Ingest Transactions (Incremental)

# COMMAND ----------

transactions_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(f"{RAW_PATH}/transactions.csv")
    .withColumn("_ingestion_ts",   F.lit(INGESTION_TS).cast(TimestampType()))
    .withColumn("_ingestion_date", F.current_date())
    .withColumn("_source_file",    F.lit("transactions.csv"))
    .withColumn("_source_system",  F.lit("PAYMENT_ENGINE"))
    # Partition by transaction month for time-based queries
    .withColumn("tx_year_month",
        F.date_format(F.col("transaction_date").cast(TimestampType()), "yyyy-MM"))
)

print(f"Transactions raw count: {transactions_raw.count()}")

(
    transactions_raw.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("tx_year_month", "_ingestion_date")
    .save(f"{BRONZE_PATH}/transactions")
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.bronze_transactions
    USING DELTA LOCATION '{BRONZE_PATH}/transactions'
""")
print("✅ bronze_transactions written successfully")

# COMMAND ----------
# MAGIC %md ## 4. Bronze Quality Check

# COMMAND ----------

print("=" * 50)
print("BRONZE LAYER — QUALITY SUMMARY")
print("=" * 50)

for table, path in [
    ("bronze_clients",      f"{BRONZE_PATH}/clients"),
    ("bronze_accounts",     f"{BRONZE_PATH}/accounts"),
    ("bronze_transactions", f"{BRONZE_PATH}/transactions"),
]:
    df = spark.read.format("delta").load(path)
    print(f"\n{table}:")
    print(f"  Rows:     {df.count():,}")
    print(f"  Columns:  {len(df.columns)}")

print("\n✅ Bronze ingestion complete!")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Bronze Layer Summary
# MAGIC | Table | Description |
# MAGIC |-------|-------------|
# MAGIC | `bronze_clients` | Raw client data from CRM |
# MAGIC | `bronze_accounts` | Raw account data from Core Banking |
# MAGIC | `bronze_transactions` | Raw transactions from Payment Engine |
# MAGIC
# MAGIC > Data is stored **as-is** from source — no transformations.
# MAGIC > Next step: [Silver Layer](./02_silver_layer)
