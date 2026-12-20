"""MeterGuard interactive analytics dashboard."""

from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATABASE_PATH = PROJECT_ROOT / "data" / "warehouse" / "meterguard.duckdb"


st.set_page_config(
    page_title="MeterGuard | Usage & Billing Intelligence",
    page_icon="🛡️",
    layout="wide",
)


@st.cache_resource
def get_connection():
    """Connect to the local DuckDB warehouse."""
    if not DATABASE_PATH.exists():
        raise FileNotFoundError(f"Database not found: {DATABASE_PATH}")
    return duckdb.connect(str(DATABASE_PATH), read_only=True)


def load_data(query):
    """Load query results into a DataFrame."""
    return get_connection().execute(query).fetchdf()


def format_inr(value):
    return f"₹{value:,.2f}"


st.title("🛡️ MeterGuard")
st.subheader("API Usage Metering & Billing Intelligence")
st.caption("PySpark | DuckDB | Streamlit | Plotly")

try:
    get_connection().execute("SELECT 1")
except Exception as exc:
    st.error(f"Warehouse connection failed: {exc}")
    st.stop()


# Load warehouse datasets
billing_data = load_data("SELECT * FROM vw_customer_billing")
usage_data = load_data("SELECT * FROM vw_customer_usage")
daily_data = load_data("SELECT * FROM vw_daily_usage ORDER BY usage_date")
endpoint_data = load_data("SELECT * FROM vw_endpoint_performance")
plan_data = load_data("SELECT * FROM vw_plan_revenue")
reconciliation = load_data("SELECT * FROM vw_billing_integrity")


# Sidebar filters
st.sidebar.title("Dashboard Controls")
st.sidebar.success("DuckDB warehouse connected")

available_plans = sorted(billing_data["plan_name"].dropna().unique())

selected_plans = st.sidebar.multiselect(
    "Subscription plans",
    options=available_plans,
    default=available_plans,
)

billing_data = billing_data[
    billing_data["plan_name"].isin(selected_plans)
]

selected_customer_ids = billing_data["customer_id"].tolist()

usage_data = usage_data[
    usage_data["customer_id"].isin(selected_customer_ids)
]

plan_data = plan_data[
    plan_data["plan_name"].isin(selected_plans)
]


# Business KPIs
st.markdown("## Business Overview")

total_customers = len(billing_data)
total_calls = int(billing_data["total_api_calls"].sum())
total_revenue = float(billing_data["total_invoice_inr"].sum())
total_overage = float(
    billing_data["overage_charge_paise"].sum() / 100
)
total_usage_units = int(usage_data["total_usage_units"].sum())

columns = st.columns(4)
columns[0].metric("Customers", f"{total_customers:,}")
columns[1].metric("API Calls", f"{total_calls:,}")
columns[2].metric("Total Revenue", format_inr(total_revenue))
columns[3].metric("Overage Revenue", format_inr(total_overage))

columns = st.columns(3)
columns[0].metric("Usage Units", f"{total_usage_units:,}")
columns[1].metric("Endpoints", f"{len(endpoint_data):,}")
columns[2].metric(
    "Average Endpoint Error Rate",
    f"{endpoint_data['error_rate_pct'].mean():.2f}%",
)


# Daily usage
st.markdown("---")
st.markdown("## API Usage Trends")

fig_daily = px.line(
    daily_data,
    x="usage_date",
    y="total_api_calls",
    markers=True,
    title="Daily API Calls",
    labels={
        "usage_date": "Date",
        "total_api_calls": "API Calls",
    },
)
fig_daily.update_layout(hovermode="x unified")
st.plotly_chart(fig_daily, use_container_width=True)


# Endpoint performance
st.markdown("---")
st.markdown("## Endpoint Performance")

col1, col2 = st.columns(2)

with col1:
    fig = px.bar(
        endpoint_data.sort_values(
            "total_api_calls", ascending=False
        ).head(15),
        x="api_name",
        y="total_api_calls",
        color="error_rate_pct",
        title="Top 15 Endpoints by API Calls",
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    fig = px.bar(
        endpoint_data.sort_values(
            "error_rate_pct", ascending=False
        ).head(15),
        x="api_name",
        y="error_rate_pct",
        title="Highest Endpoint Error Rates",
    )
    st.plotly_chart(fig, use_container_width=True)


# Plan analytics
st.markdown("---")
st.markdown("## Subscription Plan Analytics")

col1, col2 = st.columns(2)

with col1:
    fig = px.bar(
        plan_data.sort_values("total_revenue_inr", ascending=False),
        x="plan_name",
        y="total_revenue_inr",
        color="tier",
        title="Revenue by Subscription Plan",
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    fig = px.pie(
        plan_data,
        names="plan_name",
        values="customer_count",
        title="Customer Distribution by Plan",
        hole=0.45,
    )
    st.plotly_chart(fig, use_container_width=True)


# Customer billing
st.markdown("---")
st.markdown("## Customer Billing Analytics")

search = st.text_input(
    "Search customer",
    placeholder="Enter customer name or customer ID",
)

display_billing = billing_data.copy()

if search:
    mask = (
        display_billing["customer_name"]
        .astype(str)
        .str.contains(search, case=False, na=False)
        |
        display_billing["customer_id"]
        .astype(str)
        .str.contains(search, case=False, na=False)
    )
    display_billing = display_billing[mask]

display_columns = [
    "customer_id",
    "customer_name",
    "plan_name",
    "tier",
    "total_api_calls",
    "included_calls",
    "overage_calls",
    "total_invoice_inr",
]

st.dataframe(
    display_billing[display_columns].sort_values(
        "total_invoice_inr", ascending=False
    ),
    use_container_width=True,
    hide_index=True,
)


# Billing reconciliation
st.markdown("---")
st.markdown("## Billing Integrity & Reconciliation")

recon = reconciliation.iloc[0]

col1, col2, col3 = st.columns(3)
col1.metric("Silver API Calls", f"{int(recon['silver_api_calls']):,}")
col2.metric("Billed API Calls", f"{int(recon['billed_api_calls']):,}")
col3.metric(
    "Unreconciled API Calls",
    f"{int(recon['unreconciled_api_calls']):,}",
)

if recon["reconciliation_status"] == "PASS":
    st.success("Billing reconciliation passed.")
else:
    st.error("Billing reconciliation failed. Investigation required.")

st.markdown("---")
st.caption(
    "MeterGuard | Local AWS-service simulation | Portfolio demonstration"
)
