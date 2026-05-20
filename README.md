# 🏦 Medallion Finance Pipeline

> **End-to-end Medallion Architecture (Bronze → Silver → Gold) for financial data using Databricks, PySpark and Delta Lake.**
> All data is 100% synthetic — no real personal information.

[![Python](https://img.shields.io/badge/Python-3.9+-blue)](https://python.org)
[![Databricks](https://img.shields.io/badge/Databricks-Community%20Edition-orange)](https://community.cloud.databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.x-blue)](https://delta.io)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-red)](https://streamlit.io)

---

## 🎯 What this project demonstrates

| Concept | Implementation |
|---------|---------------|
| Medallion Architecture | Bronze → Silver → Gold with clear responsibilities |
| Delta Lake | MERGE incremental, partitioning, Z-ordering |
| Data Quality | Automated checks between layers — pipeline stops on failure |
| Star Schema | Fact + Dimension tables for analytics consumption |
| Single Source of Truth | All metrics defined once in Gold layer |
| PySpark | Complex transformations, deduplication, SCD Type 1 |
| Data Generator | Realistic synthetic financial data with quality issues |

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    MEDALLION FINANCE PIPELINE                │
└─────────────────────────────────────────────────────────────┘

  CSV Files (Synthetic)
       │
       ▼
  🥉 BRONZE LAYER
  ├── bronze_clients        Raw client data — CRM
  ├── bronze_accounts       Raw account data — Core Banking
  └── bronze_transactions   Raw transactions — Payment Engine
       │
       │  • No transformations
       │  • Delta Lake + ingestion metadata
       │  • Partitioned by ingestion date
       ▼
  🥈 SILVER LAYER
  ├── silver_clients        Cleansed, typed, gender standardized
  ├── silver_accounts       Deduplicated, derived columns
  └── silver_transactions   Business rules, fraud flags, CDC-ready
       │
       │  • Type casting + null handling
       │  • Deduplication
       │  • Delta MERGE for upserts
       │  • Automated quality checks
       ▼
  🥇 GOLD LAYER (Star Schema)
  ├── dim_client            Client dimension (SCD Type 1)
  ├── dim_account           Account dimension
  ├── dim_date              Date dimension (2024)
  ├── fact_transactions     Transaction fact table
  └── gold_daily_metrics    Pre-aggregated KPIs
       │
       │  • Single Source of Truth
       │  • Official metric definitions
       │  • Business-ready for BI tools
       ▼
  📊 STREAMLIT DASHBOARD
     Gold Layer visualization
```

---

## 📁 Project Structure

```
medallion-finance/
│
├── notebooks/
│   ├── 01_bronze_layer.py    # Raw ingestion to Delta Lake
│   ├── 02_silver_layer.py    # Cleanse, deduplicate, MERGE
│   └── 03_gold_layer.py      # Star Schema + metrics
│
├── data_generator/
│   └── generate_data.py      # Synthetic financial data generator
│
├── streamlit_app/
│   └── dashboard.py          # Gold layer dashboard
│
├── .github/workflows/
│   └── ci.yml                # CI pipeline
│
├── requirements.txt
└── README.md
```

---

## 🚀 Quick Start

### Option A — Databricks Community Edition (recommended)

1. **Create a free cluster** at [community.cloud.databricks.com](https://community.cloud.databricks.com)

2. **Generate synthetic data:**
```bash
pip install -r requirements.txt
python data_generator/generate_data.py
```

3. **Upload CSVs to DBFS:**
```
DBFS path: /FileStore/medallion_finance/raw/
Files: clients.csv, accounts.csv, transactions.csv
```

4. **Run notebooks in order:**
```
01_bronze_layer.py  →  02_silver_layer.py  →  03_gold_layer.py
```

### Option B — Local Dashboard (Streamlit)

```bash
pip install -r requirements.txt
streamlit run streamlit_app/dashboard.py
```
> Dashboard runs in demo mode with generated data — no Databricks needed.

---

## 📊 Data Schema

### Synthetic Data Generated
| Table | Rows | Description |
|-------|------|-------------|
| clients | 500 | Fictitious clients with CPF, segment, credit score |
| accounts | ~710 | Bank accounts with intentional duplicates |
| transactions | 10,000 | Financial transactions with fraud flags |

### Quality Issues Introduced (for Silver to fix)
- Null/empty `gender` values → standardized to `NI`
- Duplicate `account_id` records → deduplicated in Silver
- PIX transactions > R$20k → flagged as rule violation
- ~2% transactions flagged as fraud

---

## 🎯 Key Design Decisions

### Why Delta Lake over Parquet?
- **MERGE support** — incremental upserts without full table rewrite
- **ACID transactions** — pipeline failure = automatic rollback, no corrupt data
- **Data skipping** — Z-ordering on filter columns reduces scan volume
- **Time Travel** — query historical versions for auditing and debugging

### Why Star Schema in Gold?
- Fewer JOINs for analysts → better query performance
- Dimension tables reusable across multiple fact tables
- Compatible with BI tools (Power BI, Tableau, Metabase)
- In cloud, storage is cheap — denormalization is a good trade-off

### Silver Data Quality
Quality checks run **before** data is promoted to Silver.
If any check fails, the pipeline **stops** — bad data never reaches consumers.

```python
Checks implemented:
✅ No duplicate primary keys
✅ CPF not null
✅ Age between 18 and 110
✅ Gender standardized to M/F/NI
✅ Credit score in valid range (300-1000)
```

---

## 👤 Author

**Claudio Pereira Marcelino**
Senior Data Engineer | 12+ years | Itau · Santander · Bradesco · Ambev · PicPay

- 🔗 [LinkedIn](https://linkedin.com/in/claudio-marcelino-a0006324)
- 💻 [GitHub](https://github.com/claudioMjedi1979)
- 🤖 [AuditAI](https://auditai.streamlit.app)

---

## 📄 License

MIT — feel free to use and adapt.
