"""
Medallion Finance — Gold Layer Dashboard
Streamlit app consuming the Gold layer metrics.
Run: streamlit run streamlit_app/dashboard.py
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from pathlib import Path
import json

st.set_page_config(
    page_title="Medallion Finance — Gold Dashboard",
    page_icon="🏦",
    layout="wide",
)

# ── Styles ────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background: #1F4E79;
        padding: 1rem;
        border-radius: 8px;
        color: white;
        text-align: center;
    }
    .metric-value { font-size: 1.8rem; font-weight: bold; }
    .metric-label { font-size: 0.85rem; opacity: 0.8; }
</style>
""", unsafe_allow_html=True)

# ── Load Data (CSV fallback for demo without Databricks) ──────────────────────
@st.cache_data
def load_data():
    """Load gold layer data — from CSV in demo mode."""
    data_path = Path(__file__).parent.parent / "data" / "gold"

    if not data_path.exists():
        # Generate demo data inline
        import numpy as np
        import random
        from datetime import date, timedelta

        random.seed(42)
        np.random.seed(42)

        dates = [date(2024, 1, 1) + timedelta(days=i) for i in range(366)]
        segments = ['VAREJO', 'PRIME', 'PRIVATE', 'PJ']
        states   = ['SP', 'RJ', 'MG', 'RS', 'PR', 'SC', 'BA']
        tx_types = ['PIX', 'TED', 'BOLETO', 'CARTAO_CREDITO', 'CARTAO_DEBITO']

        rows = []
        for d in dates:
            for seg in segments:
                for tx in tx_types:
                    vol = random.randint(10, 500)
                    rows.append({
                        "tx_date":              d.isoformat(),
                        "tx_year_month":        d.strftime("%Y-%m"),
                        "segment":              seg,
                        "state":                random.choice(states),
                        "transaction_type":     tx,
                        "total_transactions":   vol,
                        "unique_accounts":      int(vol * 0.7),
                        "unique_clients":       int(vol * 0.6),
                        "total_gross_amount":   round(vol * random.uniform(500, 3000), 2),
                        "total_net_amount":     round(vol * random.uniform(450, 2900), 2),
                        "total_revenue":        round(vol * random.uniform(400, 2800), 2),
                        "total_fraud_loss":     round(vol * random.uniform(0, 50), 2),
                        "fraud_count":          random.randint(0, 5),
                        "rejected_count":       random.randint(0, int(vol * 0.1)),
                        "rejection_rate_pct":   round(random.uniform(0, 10), 2),
                        "high_value_count":     random.randint(0, 20),
                        "avg_transaction_amount": round(random.uniform(200, 3000), 2),
                        "avg_processing_delay_hours": round(random.uniform(0, 24), 2),
                    })

        return pd.DataFrame(rows)

    return pd.read_csv(data_path / "daily_metrics.csv")


df = load_data()
df["tx_date"] = pd.to_datetime(df["tx_date"])

# ── Sidebar Filters ───────────────────────────────────────────────────────────
st.sidebar.image("https://img.icons8.com/color/96/bank-building.png", width=60)
st.sidebar.title("🏦 Medallion Finance")
st.sidebar.caption("Gold Layer Dashboard")
st.sidebar.divider()

months = sorted(df["tx_year_month"].unique())
selected_months = st.sidebar.multiselect(
    "Mês", months, default=months[:3]
)

segments = df["segment"].unique().tolist()
selected_segments = st.sidebar.multiselect(
    "Segmento", segments, default=segments
)

tx_types = df["transaction_type"].unique().tolist()
selected_types = st.sidebar.multiselect(
    "Tipo de Transação", tx_types, default=tx_types
)

st.sidebar.divider()
st.sidebar.info("Dados 100% sintéticos gerados para demonstração da arquitetura Medallion.")

# ── Filter ────────────────────────────────────────────────────────────────────
filtered = df[
    (df["tx_year_month"].isin(selected_months)) &
    (df["segment"].isin(selected_segments)) &
    (df["transaction_type"].isin(selected_types))
]

# ── Header ────────────────────────────────────────────────────────────────────
st.title("🏦 Medallion Finance — Gold Layer Dashboard")
st.caption("Camada Gold · Star Schema · Single Source of Truth · Dados 100% sintéticos")
st.divider()

# ── KPI Cards ────────────────────────────────────────────────────────────────
col1, col2, col3, col4, col5 = st.columns(5)

total_tx     = int(filtered["total_transactions"].sum())
total_rev    = filtered["total_revenue"].sum()
total_fraud  = filtered["total_fraud_loss"].sum()
avg_rejection= filtered["rejection_rate_pct"].mean()
unique_acc   = int(filtered["unique_accounts"].sum())

col1.metric("💳 Transações",      f"{total_tx:,.0f}")
col2.metric("💰 Receita Líquida", f"R$ {total_rev/1e6:.1f}M")
col3.metric("🚨 Perda Fraude",    f"R$ {total_fraud/1e3:.0f}K")
col4.metric("❌ Taxa Rejeição",   f"{avg_rejection:.1f}%")
col5.metric("🏦 Contas Únicas",   f"{unique_acc:,.0f}")

st.divider()

# ── Row 1: Revenue by month + Transaction type mix ────────────────────────────
col1, col2 = st.columns([3, 2])

with col1:
    monthly = (
        filtered.groupby("tx_year_month")
        .agg(total_revenue=("total_revenue", "sum"),
             total_transactions=("total_transactions", "sum"))
        .reset_index()
        .sort_values("tx_year_month")
    )
    fig = go.Figure()
    fig.add_bar(x=monthly["tx_year_month"], y=monthly["total_revenue"],
                name="Receita", marker_color="#1F4E79")
    fig.add_scatter(x=monthly["tx_year_month"], y=monthly["total_transactions"],
                    name="Transações", yaxis="y2",
                    line=dict(color="#E67E22", width=2))
    fig.update_layout(
        title="Receita e Volume por Mês",
        yaxis=dict(title="Receita (R$)"),
        yaxis2=dict(title="Transações", overlaying="y", side="right"),
        legend=dict(x=0, y=1.1, orientation="h"),
        height=320,
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    tx_mix = (
        filtered.groupby("transaction_type")["total_transactions"]
        .sum().reset_index()
        .sort_values("total_transactions", ascending=False)
    )
    fig2 = px.pie(tx_mix, names="transaction_type", values="total_transactions",
                  title="Mix de Canais", hole=0.4,
                  color_discrete_sequence=px.colors.sequential.Blues_r)
    fig2.update_layout(height=320)
    st.plotly_chart(fig2, use_container_width=True)

# ── Row 2: Revenue by segment + Fraud by month ────────────────────────────────
col1, col2 = st.columns(2)

with col1:
    seg_rev = (
        filtered.groupby("segment")["total_revenue"]
        .sum().reset_index()
        .sort_values("total_revenue", ascending=True)
    )
    fig3 = px.bar(seg_rev, x="total_revenue", y="segment",
                  orientation="h", title="Receita por Segmento",
                  color="total_revenue",
                  color_continuous_scale="Blues")
    fig3.update_layout(height=300, showlegend=False)
    st.plotly_chart(fig3, use_container_width=True)

with col2:
    fraud_monthly = (
        filtered.groupby("tx_year_month")
        .agg(fraud_loss=("total_fraud_loss", "sum"),
             fraud_count=("fraud_count", "sum"))
        .reset_index().sort_values("tx_year_month")
    )
    fig4 = px.bar(fraud_monthly, x="tx_year_month", y="fraud_loss",
                  title="Perda com Fraude por Mês (R$)",
                  color_discrete_sequence=["#C0392B"])
    fig4.update_layout(height=300)
    st.plotly_chart(fig4, use_container_width=True)

# ── Row 3: Rejection rate + Avg ticket ───────────────────────────────────────
col1, col2 = st.columns(2)

with col1:
    rej_type = (
        filtered.groupby("transaction_type")["rejection_rate_pct"]
        .mean().reset_index()
        .sort_values("rejection_rate_pct", ascending=False)
    )
    fig5 = px.bar(rej_type, x="transaction_type", y="rejection_rate_pct",
                  title="Taxa de Rejeição por Tipo (%)",
                  color="rejection_rate_pct",
                  color_continuous_scale="Reds")
    fig5.update_layout(height=300, showlegend=False)
    st.plotly_chart(fig5, use_container_width=True)

with col2:
    avg_ticket = (
        filtered.groupby(["tx_year_month", "segment"])["avg_transaction_amount"]
        .mean().reset_index()
        .sort_values("tx_year_month")
    )
    fig6 = px.line(avg_ticket, x="tx_year_month", y="avg_transaction_amount",
                   color="segment", title="Ticket Médio por Segmento (R$)",
                   color_discrete_sequence=px.colors.qualitative.Set2)
    fig6.update_layout(height=300)
    st.plotly_chart(fig6, use_container_width=True)

# ── Architecture section ──────────────────────────────────────────────────────
st.divider()
with st.expander("📐 Arquitetura — Medallion Pipeline"):
    st.markdown("""
    ```
    RAW DATA (CSV)
         │
         ▼
    🥉 BRONZE — Dado bruto, Delta Lake, sem transformação
         │    Particionado por data de ingestão
         │    Metadados: _source_system, _ingestion_ts
         ▼
    🥈 SILVER — Limpeza, tipagem, deduplicação
         │    Delta MERGE para upserts incrementais
         │    Checks de qualidade automáticos
         │    Regras de negócio aplicadas
         ▼
    🥇 GOLD  — Star Schema (Fato + Dimensões)
              Métricas centralizadas (Single Source of Truth)
              Pre-agregações para performance
              Acesso controlado por Unity Catalog
    ```
    **Stack:** PySpark · Delta Lake · Databricks · Python · Streamlit
    """)

st.caption("🔗 github.com/claudioMjedi1979/medallion-finance-pipeline · Dados 100% sintéticos")
