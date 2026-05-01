"""
app.py — Transaction Monitoring Dashboard
Fixed for pandas 3.0+ using SQLAlchemy engine instead of raw psycopg2 connection.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st
import pandas as pd
import plotly.express as px
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

# ─────────────────────────────────────────────
# SQLAlchemy engine — required for pandas 3.0+
# ─────────────────────────────────────────────
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "banking_pipeline")
DB_USER = os.getenv("DB_USER", "pipeline_user")
DB_PASS = os.getenv("DB_PASSWORD", "pipeline_pass")

DATABASE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

@st.cache_resource
def get_engine():
    return create_engine(DATABASE_URL)

@st.cache_data(ttl=30)
def query(sql: str) -> pd.DataFrame:
    engine = get_engine()
    with engine.connect() as conn:
        return pd.read_sql(text(sql), conn)

def safe_int(val):
    try:
        return int(val or 0)
    except (ValueError, TypeError):
        return 0

def safe_float(val):
    try:
        return float(val or 0)
    except (ValueError, TypeError):
        return 0.0

# ─────────────────────────────────────────────
# PAGE CONFIG
# ─────────────────────────────────────────────
st.set_page_config(
    page_title="Banking Transaction Monitor",
    page_icon="🏦",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─────────────────────────────────────────────
# SIDEBAR
# ─────────────────────────────────────────────
st.sidebar.image("https://img.icons8.com/fluency/96/bank-building.png", width=64)
st.sidebar.title("🏦 Banking Pipeline")
st.sidebar.markdown("**Transaction Monitoring**")
st.sidebar.markdown("---")

page = st.sidebar.radio(
    "Navigation",
    ["📊 Overview", "🚨 Fraud Monitor", "👤 User Risk", "🗄️ Audit Log", "🏦 Bronze Raw"],
)

st.sidebar.markdown("---")
st.sidebar.caption("University of Nyíregyháza")
st.sidebar.caption("BSc CS — Mohd Salman Gazi")
st.sidebar.caption("Medallion Architecture: Bronze → Silver → Gold")

if st.sidebar.button("🔄 Refresh Data"):
    st.cache_data.clear()
    st.rerun()

# ══════════════════════════════════════════════
# PAGE 1: OVERVIEW
# ══════════════════════════════════════════════
if page == "📊 Overview":
    st.title("📊 Transaction Overview")
    st.markdown("Real-time KPIs derived from the **Gold layer** — aggregated from Silver transactions.")

    with st.spinner("Loading KPIs..."):
        kpi = query("""
            SELECT
                SUM(total_transactions)      AS total_txns,
                SUM(fraud_flagged_count)     AS total_fraud,
                ROUND(AVG(fraud_rate_pct),4) AS avg_fraud_rate
            FROM gold.fraud_summary
        """)
        volume   = query("SELECT ROUND(SUM(amount),2) AS total_vol FROM silver.transactions")
        rejected = query("SELECT COUNT(*) AS cnt FROM silver.rejected_records")

    if kpi.empty or kpi.iloc[0]["total_txns"] is None:
        st.warning("⚠️ No data found. Run this in your terminal first:")
        st.code("python run_pipeline.py --generate")
        st.stop()

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Total Transactions", safe_int(kpi.iloc[0]["total_txns"]))
    c2.metric("Total Volume (€)",   f"€{safe_float(volume.iloc[0]['total_vol']):,.2f}")
    c3.metric("Fraud Flags",        safe_int(kpi.iloc[0]["total_fraud"]))
    c4.metric("Avg Fraud Rate",     f"{safe_float(kpi.iloc[0]['avg_fraud_rate']):.2f}%")
    c5.metric("Rejected Records",   safe_int(rejected.iloc[0]["cnt"]))

    st.markdown("---")

    with st.spinner("Loading charts..."):
        daily = query("""
            SELECT summary_date, total_transactions, fraud_flagged_count, fraud_rate_pct
            FROM gold.fraud_summary ORDER BY summary_date
        """)
        cat = query("""
            SELECT merchant_category, ROUND(SUM(amount),2) AS total
            FROM silver.transactions WHERE merchant_category IS NOT NULL
            GROUP BY merchant_category ORDER BY total DESC
        """)
        txn_types = query("""
            SELECT transaction_type, COUNT(*) AS count
            FROM silver.transactions GROUP BY transaction_type ORDER BY count DESC
        """)

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Daily Transaction Volume")
        if not daily.empty:
            fig = px.bar(daily, x="summary_date", y="total_transactions",
                         color_discrete_sequence=["#3B82F6"],
                         labels={"summary_date": "Date", "total_transactions": "Transactions"})
            fig.update_layout(margin=dict(l=0,r=0,t=20,b=0))
            st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Daily Fraud Rate (%)")
        if not daily.empty:
            fig2 = px.line(daily, x="summary_date", y="fraud_rate_pct",
                           markers=True, color_discrete_sequence=["#EF4444"],
                           labels={"summary_date": "Date", "fraud_rate_pct": "Fraud Rate (%)"})
            fig2.update_layout(margin=dict(l=0,r=0,t=20,b=0))
            st.plotly_chart(fig2, use_container_width=True)

    col3, col4 = st.columns(2)
    with col3:
        st.subheader("Spend by Merchant Category")
        if not cat.empty:
            fig3 = px.pie(cat, names="merchant_category", values="total",
                          color_discrete_sequence=px.colors.qualitative.Set3)
            st.plotly_chart(fig3, use_container_width=True)

    with col4:
        st.subheader("Transaction Types")
        if not txn_types.empty:
            fig4 = px.bar(txn_types, x="transaction_type", y="count",
                          color="transaction_type",
                          color_discrete_sequence=px.colors.qualitative.Pastel)
            fig4.update_layout(showlegend=False)
            st.plotly_chart(fig4, use_container_width=True)


# ══════════════════════════════════════════════
# PAGE 2: FRAUD MONITOR
# ══════════════════════════════════════════════
elif page == "🚨 Fraud Monitor":
    st.title("🚨 Fraud Detection Monitor")
    st.markdown("Rule-based fraud flags — **MiFID II / GDPR Article 22 compliant** (fully explainable).")

    with st.spinner("Loading fraud statistics..."):
        fraud_kpi = query("""
            SELECT
                SUM(fraud_flagged_count) AS total_flags,
                SUM(high_value_flags)    AS high_value,
                SUM(velocity_flags)      AS velocity,
                ROUND(AVG(fraud_rate_pct),4) AS avg_rate
            FROM gold.fraud_summary
        """)
        fraud_trend = query("""
            SELECT summary_date, high_value_flags, velocity_flags
            FROM gold.fraud_summary ORDER BY summary_date
        """)
        flagged = query("""
            SELECT transaction_id, account_id, user_id, transaction_type,
                   amount, currency, merchant_name,
                   TO_CHAR(transaction_ts, 'YYYY-MM-DD HH24:MI:SS') AS transaction_ts,
                   fraud_reason
            FROM silver.transactions
            WHERE is_fraud_flagged = TRUE
            ORDER BY transaction_ts DESC LIMIT 100
        """)

    if not fraud_kpi.empty:
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total Fraud Flags",  safe_int(fraud_kpi.iloc[0]["total_flags"]))
        c2.metric("Rule 1: High-Value", safe_int(fraud_kpi.iloc[0]["high_value"]))
        c3.metric("Rule 2: Velocity",   safe_int(fraud_kpi.iloc[0]["velocity"]))
        c4.metric("Avg Fraud Rate",     f"{safe_float(fraud_kpi.iloc[0]['avg_rate']):.3f}%")

    st.markdown("---")
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Fraud Flags by Rule Type")
        if not fraud_kpi.empty:
            rule_df = pd.DataFrame({
                "Rule":  ["HIGH_VALUE", "VELOCITY"],
                "Count": [safe_int(fraud_kpi.iloc[0]["high_value"]),
                          safe_int(fraud_kpi.iloc[0]["velocity"])],
            })
            fig = px.bar(rule_df, x="Rule", y="Count", color="Rule",
                         color_discrete_map={"HIGH_VALUE": "#F59E0B", "VELOCITY": "#EF4444"})
            fig.update_layout(showlegend=False)
            st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Daily Fraud Flags Trend")
        if not fraud_trend.empty:
            fig2 = px.line(fraud_trend, x="summary_date",
                           y=["high_value_flags", "velocity_flags"], markers=True,
                           color_discrete_map={"high_value_flags": "#F59E0B",
                                               "velocity_flags":   "#EF4444"},
                           labels={"summary_date": "Date", "value": "Flags"})
            st.plotly_chart(fig2, use_container_width=True)

    st.subheader("🔍 Flagged Transactions")
    if not flagged.empty:
        st.dataframe(flagged, use_container_width=True)
    else:
        st.info("No fraud flags detected yet.")


# ══════════════════════════════════════════════
# PAGE 3: USER RISK
# ══════════════════════════════════════════════
elif page == "👤 User Risk":
    st.title("👤 User Risk Profiles")
    st.markdown("Risk scoring based on fraud flag frequency — deterministic, explainable (thesis §5.2).")

    with st.spinner("Loading risk profiles..."):
        risk_counts = query("""
            SELECT risk_label, COUNT(*) AS users
            FROM gold.user_risk_profile
            GROUP BY risk_label ORDER BY risk_label
        """)
        scores = query("SELECT risk_score, risk_label FROM gold.user_risk_profile")
        profiles = query("""
            SELECT user_id, full_name, total_transactions, total_amount,
                   fraud_flag_count, risk_score, risk_label,
                   TO_CHAR(last_updated, 'YYYY-MM-DD HH24:MI:SS') AS last_updated
            FROM gold.user_risk_profile ORDER BY risk_score DESC
        """)

    if not risk_counts.empty:
        c1, c2, c3 = st.columns(3)
        for _, row in risk_counts.iterrows():
            label = str(row["risk_label"])
            count = safe_int(row["users"])
            if label == "HIGH":
                c1.metric("🔴 HIGH Risk Users",   count)
            elif label == "MEDIUM":
                c2.metric("🟡 MEDIUM Risk Users", count)
            else:
                c3.metric("🟢 LOW Risk Users",    count)

    st.markdown("---")
    col1, col2 = st.columns([1, 2])

    with col1:
        st.subheader("Risk Distribution")
        if not risk_counts.empty:
            color_map = {"HIGH": "#EF4444", "MEDIUM": "#F59E0B", "LOW": "#22C55E"}
            fig = px.pie(risk_counts, names="risk_label", values="users",
                         color="risk_label", color_discrete_map=color_map)
            st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Risk Score Distribution")
        if not scores.empty:
            color_map = {"HIGH": "#EF4444", "MEDIUM": "#F59E0B", "LOW": "#22C55E"}
            fig2 = px.histogram(scores, x="risk_score", color="risk_label",
                                nbins=20, color_discrete_map=color_map,
                                labels={"risk_score": "Risk Score"})
            st.plotly_chart(fig2, use_container_width=True)

    st.subheader("All User Risk Profiles")
    risk_filter = st.multiselect("Filter by Risk Level", ["HIGH", "MEDIUM", "LOW"],
                                 default=["HIGH", "MEDIUM", "LOW"])
    if not profiles.empty:
        st.dataframe(profiles[profiles["risk_label"].isin(risk_filter)],
                     use_container_width=True)


# ══════════════════════════════════════════════
# PAGE 4: AUDIT LOG
# ══════════════════════════════════════════════
elif page == "🗄️ Audit Log":
    st.title("🗄️ Pipeline Audit Log")
    st.markdown("Full execution traceability — satisfies GDPR and MiFID II audit requirements.")

    with st.spinner("Loading audit logs..."):
        audit = query("""
            SELECT run_id, pipeline_stage, status,
                   rows_read, rows_written, rows_rejected, fraud_flags_raised,
                   ROUND(duration_seconds, 3) AS duration_s,
                   TO_CHAR(started_at, 'YYYY-MM-DD HH24:MI:SS') AS started_at,
                   error_message
            FROM audit.pipeline_logs
            ORDER BY started_at DESC LIMIT 200
        """)

    if not audit.empty:
        c1, c2, c3 = st.columns(3)
        c1.metric("Pipeline Runs",    audit["run_id"].nunique())
        c2.metric("Stage Executions", len(audit))
        c3.metric("Failed Stages",    int((audit["status"] == "FAILED").sum()))

        st.markdown("---")
        st.subheader("Recent Executions")

        def highlight_status(row):
            if row["status"] == "FAILED":
                return ["background-color: #FEE2E2"] * len(row)
            elif row["status"] == "SUCCESS":
                return ["background-color: #DCFCE7"] * len(row)
            return [""] * len(row)

        st.dataframe(audit.style.apply(highlight_status, axis=1), use_container_width=True)

        st.subheader("Stage Duration Comparison (seconds)")
        dur = audit[audit["duration_s"].notna()][["pipeline_stage", "duration_s"]]
        if not dur.empty:
            fig = px.box(dur, x="pipeline_stage", y="duration_s", color="pipeline_stage",
                         labels={"pipeline_stage": "Stage", "duration_s": "Duration (s)"})
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No audit logs found. Run the pipeline first.")


# ══════════════════════════════════════════════
# PAGE 5: BRONZE RAW
# ══════════════════════════════════════════════
elif page == "🏦 Bronze Raw":
    st.title("🏦 Bronze Layer — Raw Data Inspection")
    st.markdown("Immutable raw transaction landing zone. Records are **never modified** after ingestion.")

    with st.spinner("Loading bronze statistics..."):
        bronze_stats = query("""
            SELECT COUNT(*) AS total_records,
                   TO_CHAR(MIN(ingested_at), 'YYYY-MM-DD HH24:MI:SS') AS first_ingestion,
                   TO_CHAR(MAX(ingested_at), 'YYYY-MM-DD HH24:MI:SS') AS last_ingestion
            FROM bronze.raw_transactions
        """)
        status_dist = query("""
            SELECT status, COUNT(*) AS count
            FROM bronze.raw_transactions GROUP BY status ORDER BY count DESC
        """)

    if not bronze_stats.empty:
        c1, c2, c3 = st.columns(3)
        c1.metric("Total Raw Records", safe_int(bronze_stats.iloc[0]["total_records"]))
        c2.metric("First Ingestion",   str(bronze_stats.iloc[0]["first_ingestion"] or "N/A"))
        c3.metric("Latest Ingestion",  str(bronze_stats.iloc[0]["last_ingestion"] or "N/A"))

    st.markdown("---")
    limit = st.slider("Records to display", 10, 200, 50)

    with st.spinner("Loading raw records..."):
        raw = query(f"""
            SELECT transaction_id, account_id, user_id, transaction_type,
                   amount, currency, merchant_name,
                   TO_CHAR(transaction_ts::timestamptz, 'YYYY-MM-DD HH24:MI:SS') AS transaction_ts,
                   status,
                   TO_CHAR(ingested_at, 'YYYY-MM-DD HH24:MI:SS') AS ingested_at
            FROM bronze.raw_transactions
            ORDER BY ingested_at DESC LIMIT {limit}
        """)

    if not raw.empty:
        st.dataframe(raw, use_container_width=True)

    st.subheader("Status Distribution in Bronze")
    if not status_dist.empty:
        fig = px.bar(status_dist, x="status", y="count", color="status",
                     color_discrete_map={"COMPLETED": "#22C55E",
                                         "PENDING":   "#F59E0B",
                                         "FAILED":    "#EF4444"})
        st.plotly_chart(fig, use_container_width=True)