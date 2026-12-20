"""MeterGuard REST API for usage, billing and integrity analytics."""

from pathlib import Path
from typing import Optional

import duckdb
from fastapi import FastAPI, HTTPException, Query


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATABASE_PATH = (
    PROJECT_ROOT / "data" / "warehouse" / "meterguard.duckdb"
)

app = FastAPI(
    title="MeterGuard API",
    description=(
        "API Usage Metering, Billing Intelligence "
        "and Billing Integrity Monitoring"
    ),
    version="1.0.0",
)


def get_connection():
    """Open a read-only DuckDB connection."""
    if not DATABASE_PATH.exists():
        raise FileNotFoundError(
            f"Warehouse database not found: {DATABASE_PATH}"
        )
    return duckdb.connect(str(DATABASE_PATH), read_only=True)


def query_database(sql, parameters=None):
    """Execute a read-only analytics query."""
    connection = get_connection()
    try:
        result = connection.execute(
            sql, parameters or []
        ).fetchdf()
        return result.to_dict(orient="records")
    finally:
        connection.close()


@app.get("/")
def root():
    return {
        "application": "MeterGuard",
        "description": "API Usage Metering and Billing Intelligence",
        "version": "1.0.0",
        "status": "running",
        "documentation": "/docs",
    }


@app.get("/health")
def health():
    try:
        connection = get_connection()
        connection.execute("SELECT 1")
        connection.close()
        return {
            "status": "healthy",
            "database": "connected",
        }
    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Health check failed: {exc}",
        ) from exc


@app.get("/api/metrics")
def get_metrics():
    rows = query_database(
        """
        SELECT
            COUNT(*) AS total_customers,
            SUM(total_api_calls) AS total_api_calls,
            SUM(total_invoice_paise) / 100.0 AS total_revenue_inr,
            SUM(overage_charge_paise) / 100.0
                AS overage_revenue_inr
        FROM vw_customer_billing
        """
    )
    return rows[0]


@app.get("/api/customers")
def get_customers(
    limit: int = Query(default=100, ge=1, le=1000),
    search: Optional[str] = None,
):
    sql = """
        SELECT *
        FROM vw_customer_usage
    """
    parameters = []

    if search:
        sql += """
            WHERE LOWER(customer_name) LIKE LOWER(?)
            OR LOWER(customer_id) LIKE LOWER(?)
        """
        search_value = f"%{search}%"
        parameters.extend([search_value, search_value])

    sql += " ORDER BY total_api_calls DESC LIMIT ?"
    parameters.append(limit)

    return query_database(sql, parameters)


@app.get("/api/billing")
def get_billing(
    limit: int = Query(default=100, ge=1, le=1000),
    plan_name: Optional[str] = None,
):
    sql = """
        SELECT *
        FROM vw_customer_billing
    """
    parameters = []

    if plan_name:
        sql += " WHERE plan_name = ?"
        parameters.append(plan_name)

    sql += " ORDER BY total_invoice_inr DESC LIMIT ?"
    parameters.append(limit)

    return query_database(sql, parameters)


@app.get("/api/endpoints")
def get_endpoints(
    limit: int = Query(default=50, ge=1, le=100),
):
    return query_database(
        """
        SELECT *
        FROM vw_endpoint_performance
        ORDER BY total_api_calls DESC
        LIMIT ?
        """,
        [limit],
    )


@app.get("/api/reconciliation")
def get_reconciliation():
    rows = query_database(
        "SELECT * FROM vw_billing_integrity"
    )
    return rows[0]


@app.get("/api/daily-usage")
def get_daily_usage():
    return query_database(
        """
        SELECT *
        FROM vw_daily_usage
        ORDER BY usage_date
        """
    )


@app.get("/api/plans")
def get_plans():
    return query_database(
        """
        SELECT *
        FROM vw_plan_revenue
        ORDER BY total_revenue_inr DESC
        """
    )
