# Databricks notebook source
# MAGIC %md
# MAGIC # 🥇 Gold Layer — Star Schema & Business Metrics
# MAGIC **Medallion Finance Pipeline**
# MAGIC
# MAGIC This notebook builds the Gold layer:
# MAGIC - **Fact table**: `fact_transactions` — one row per transaction
# MAGIC - **Dimension tables**: `dim_client`, `dim_account`, `dim_date`
# MAGIC - **Metrics table**: `gold_daily_metrics` — pre-aggregated KPIs
# MAGIC - Single Source of Truth for all business metrics
# MAGIC
# MAGIC > All metrics definitions are documented here and in the data catalog.
# MAGIC > **No metric should be calculated outside this layer.**

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

DATABASE    = "medallion_finance"
SILVER_PATH = "/FileStore/medallion_finance/silver"
GOLD_PATH   = "/FileStore/medallion_finance/gold"

# Load Silver tables
silver_clients = spark.read.format("delta").load(f"{SILVER_PATH}/clients")
silver_accounts= spark.read.format("delta").load(f"{SILVER_PATH}/accounts")
silver_tx      = spark.read.format("delta").load(f"{SILVER_PATH}/transactions")

print("Silver tables loaded.")

# COMMAND ----------
# MAGIC %md ## 1. Dimension — dim_client

# COMMAND ----------

dim_client = (
    silver_clients
    .select(
        # Natural key
        F.col("client_id"),
        # Descriptive attributes
        F.col("name").alias("client_name"),
        F.col("state"),
        F.col("city"),
        F.col("segment"),
        F.col("gender"),
        F.col("age"),
        F.col("credit_tier"),
        F.col("income_tier"),
        F.col("is_active"),
        # SCD Type 1 — latest value wins
        F.col("credit_score"),
        F.col("monthly_income"),
        # Metadata
        F.current_timestamp().alias("_gold_ts"),
    )
)

dim_client_path = f"{GOLD_PATH}/dim_client"
(
    dim_client.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(dim_client_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.dim_client
    USING DELTA LOCATION '{dim_client_path}'
""")
print(f"✅ dim_client: {dim_client.count():,} rows")

# COMMAND ----------
# MAGIC %md ## 2. Dimension — dim_account

# COMMAND ----------

dim_account = (
    silver_accounts
    .select(
        F.col("account_id"),
        F.col("client_id"),
        F.col("account_number"),
        F.col("agency"),
        F.col("account_type"),
        F.col("status").alias("account_status"),
        F.col("balance"),
        F.col("limit_credit"),
        F.col("is_overdrawn"),
        F.col("days_since_opened"),
        F.current_timestamp().alias("_gold_ts"),
    )
)

dim_account_path = f"{GOLD_PATH}/dim_account"
(
    dim_account.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(dim_account_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.dim_account
    USING DELTA LOCATION '{dim_account_path}'
""")
print(f"✅ dim_account: {dim_account.count():,} rows")

# COMMAND ----------
# MAGIC %md ## 3. Dimension — dim_date

# COMMAND ----------

from pyspark.sql import Row

# Generate date dimension for full year
date_rows = []
from datetime import date, timedelta
d = date(2024, 1, 1)
while d <= date(2024, 12, 31):
    date_rows.append(Row(
        date_key       = int(d.strftime("%Y%m%d")),
        full_date      = d.isoformat(),
        year           = d.year,
        month          = d.month,
        month_name     = d.strftime("%B"),
        quarter        = (d.month - 1) // 3 + 1,
        week_of_year   = d.isocalendar()[1],
        day_of_week    = d.isoweekday(),
        day_name       = d.strftime("%A"),
        is_weekend     = d.isoweekday() in [6, 7],
        is_month_end   = (d + timedelta(days=1)).month != d.month,
        semester       = 1 if d.month <= 6 else 2,
    ))
    d += timedelta(days=1)

dim_date = spark.createDataFrame(date_rows)

dim_date_path = f"{GOLD_PATH}/dim_date"
(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(dim_date_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.dim_date
    USING DELTA LOCATION '{dim_date_path}'
""")
print(f"✅ dim_date: {dim_date.count():,} rows")

# COMMAND ----------
# MAGIC %md ## 4. Fact Table — fact_transactions

# COMMAND ----------
# MAGIC %md
# MAGIC ### Metric Definitions (Single Source of Truth)
# MAGIC | Metric | Definition |
# MAGIC |--------|-----------|
# MAGIC | `gross_amount` | Transaction amount as received |
# MAGIC | `net_amount` | Amount only for APPROVED transactions |
# MAGIC | `is_revenue` | True if APPROVED and not fraud |
# MAGIC | `fraud_loss` | Amount lost to fraud (APPROVED + fraud_flag) |

# COMMAND ----------

fact_transactions = (
    silver_tx
    # Join with dim_account to get client_id
    .join(
        silver_accounts.select("account_id", "client_id", "account_type"),
        on="account_id", how="left"
    )
    # Date key for joining dim_date
    .withColumn("date_key",
        F.date_format("tx_date", "yyyyMMdd").cast(IntegerType()))

    # ── OFFICIAL METRIC DEFINITIONS ───────────────────────────────────────────
    .withColumn("gross_amount", F.col("amount"))

    .withColumn("net_amount",
        F.when(F.col("status") == "APROVADA", F.col("amount"))
         .otherwise(F.lit(0.0)))

    .withColumn("is_revenue",
        F.when(
            (F.col("status") == "APROVADA") & (~F.col("is_fraud_flag")),
            True
        ).otherwise(False))

    .withColumn("fraud_loss",
        F.when(
            (F.col("status") == "APROVADA") & F.col("is_fraud_flag"),
            F.col("amount")
        ).otherwise(F.lit(0.0)))

    .withColumn("is_rejected",
        F.when(F.col("status") == "REJEITADA", True).otherwise(False))

    .withColumn("_gold_ts", F.current_timestamp())

    .select(
        # Keys
        "transaction_id",
        "account_id",
        "client_id",
        "date_key",
        "tx_date",
        "tx_year_month",
        # Transaction attributes
        "transaction_type",
        "channel",
        "merchant_category",
        "status",
        "currency",
        "is_weekend",
        "tx_hour",
        # Metrics (OFFICIAL DEFINITIONS)
        "gross_amount",
        "net_amount",
        "is_revenue",
        "fraud_loss",
        "is_rejected",
        "is_fraud_flag",
        "is_high_value",
        "processing_delay_hours",
        "_gold_ts",
    )
)

fact_tx_path = f"{GOLD_PATH}/fact_transactions"
(
    fact_transactions.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("tx_year_month")
    .save(fact_tx_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.fact_transactions
    USING DELTA LOCATION '{fact_tx_path}'
""")
print(f"✅ fact_transactions: {fact_transactions.count():,} rows")

# COMMAND ----------
# MAGIC %md ## 5. Pre-Aggregated KPIs — gold_daily_metrics

# COMMAND ----------

gold_daily_metrics = (
    fact_transactions
    .join(dim_client.select("client_id", "segment", "state", "credit_tier"),
          on="client_id", how="left")
    .groupBy("tx_date", "tx_year_month", "segment", "state", "transaction_type")
    .agg(
        # Volume
        F.count("transaction_id").alias("total_transactions"),
        F.countDistinct("account_id").alias("unique_accounts"),
        F.countDistinct("client_id").alias("unique_clients"),

        # Revenue metrics
        F.sum("gross_amount").alias("total_gross_amount"),
        F.sum("net_amount").alias("total_net_amount"),
        F.sum(F.when(F.col("is_revenue"), F.col("net_amount")).otherwise(0))
         .alias("total_revenue"),

        # Fraud metrics
        F.sum("fraud_loss").alias("total_fraud_loss"),
        F.sum(F.col("is_fraud_flag").cast("int")).alias("fraud_count"),

        # Rejection metrics
        F.sum(F.col("is_rejected").cast("int")).alias("rejected_count"),
        F.round(
            F.sum(F.col("is_rejected").cast("int")) /
            F.count("transaction_id") * 100, 2
        ).alias("rejection_rate_pct"),

        # High value
        F.sum(F.col("is_high_value").cast("int")).alias("high_value_count"),
        F.sum(F.when(F.col("is_high_value"), F.col("gross_amount")).otherwise(0))
         .alias("high_value_total_amount"),

        # Performance
        F.round(F.avg("processing_delay_hours"), 2).alias("avg_processing_delay_hours"),
        F.round(F.avg("gross_amount"), 2).alias("avg_transaction_amount"),
        F.max("gross_amount").alias("max_transaction_amount"),
    )
    .withColumn("_gold_ts", F.current_timestamp())
)

gold_metrics_path = f"{GOLD_PATH}/daily_metrics"
(
    gold_daily_metrics.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("tx_year_month")
    .save(gold_metrics_path)
)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DATABASE}.gold_daily_metrics
    USING DELTA LOCATION '{gold_metrics_path}'
""")
print(f"✅ gold_daily_metrics: {gold_daily_metrics.count():,} rows")

# COMMAND ----------
# MAGIC %md ## 6. Validation — Gold Business Rules

# COMMAND ----------

print("\n" + "="*55)
print("GOLD LAYER — BUSINESS VALIDATION")
print("="*55)

total_tx     = fact_transactions.count()
total_rev    = fact_transactions.agg(F.sum("net_amount")).collect()[0][0]
total_fraud  = fact_transactions.agg(F.sum("fraud_loss")).collect()[0][0]
rejected     = fact_transactions.filter(F.col("is_rejected")).count()
fraud_count  = fact_transactions.filter(F.col("is_fraud_flag")).count()

print(f"\n  Total transactions:  {total_tx:>10,}")
print(f"  Total net revenue:   R$ {total_rev:>14,.2f}")
print(f"  Total fraud loss:    R$ {total_fraud:>14,.2f}")
print(f"  Rejected count:      {rejected:>10,}")
print(f"  Fraud flagged:       {fraud_count:>10,}")
print(f"  Rejection rate:      {rejected/total_tx*100:>9.2f}%")
print(f"  Fraud rate:          {fraud_count/total_tx*100:>9.2f}%")

# Validate: net_amount must be 0 for non-approved
invalid_net = fact_transactions.filter(
    (F.col("status") != "APROVADA") & (F.col("net_amount") > 0)
).count()
print(f"\n  net_amount rule:     {'✅ PASS' if invalid_net == 0 else '❌ FAIL'}")

print(f"\n✅ Gold layer complete!")
print("""
  Tables created:
  ├── dim_client          — Client dimension
  ├── dim_account         — Account dimension
  ├── dim_date            — Date dimension (2024)
  ├── fact_transactions   — Transaction fact table
  └── gold_daily_metrics  — Pre-aggregated KPIs
""")
