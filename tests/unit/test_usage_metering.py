"""Tests for MeterGuard usage metering."""

import duckdb
import pytest

from src.metering.usage_metering import UsageMeteringService


@pytest.fixture
def metering_service(tmp_path):
    """Create a temporary warehouse with test customer data."""

    database_path = tmp_path / "test_warehouse.duckdb"

    connection = duckdb.connect(str(database_path))

    connection.execute("""
        CREATE TABLE vw_customer_usage (
            customer_id VARCHAR,
            customer_name VARCHAR,
            total_api_calls BIGINT,
            total_usage_units BIGINT
        )
    """)

    connection.execute("""
        CREATE TABLE vw_customer_billing (
            customer_id VARCHAR,
            plan_name VARCHAR,
            tier VARCHAR,
            included_calls BIGINT,
            overage_calls BIGINT,
            subscription_fee_paise BIGINT,
            overage_charge_paise BIGINT,
            total_invoice_paise BIGINT,
            total_invoice_inr DOUBLE
        )
    """)

    connection.execute("""
        INSERT INTO vw_customer_usage VALUES
        ('CUST001', 'Customer One', 100, 250),
        ('CUST002', 'Customer Two', 1200, 3000)
    """)

    connection.execute("""
        INSERT INTO vw_customer_billing VALUES
        ('CUST001', 'STARTER', 'STARTER', 500, 0, 0, 0, 0, 0),
        ('CUST002', 'BUSINESS', 'BUSINESS', 1000, 200, 10000, 500, 10500, 105.0)
    """)

    connection.close()

    return UsageMeteringService(database_path)


def test_customer_metering(metering_service):
    records = metering_service.get_customer_metering(
        "CUST001"
    )

    assert len(records) == 1
    assert records[0]["total_api_calls"] == 100
    assert records[0]["total_usage_units"] == 250
    assert records[0]["calculated_overage_calls"] == 0
    assert records[0]["usage_status"] == "WITHIN_LIMIT"
    assert records[0]["utilization_pct"] == 20.0


def test_over_limit_customer(metering_service):
    records = metering_service.get_customer_metering(
        "CUST002"
    )

    assert len(records) == 1
    assert records[0]["calculated_overage_calls"] == 200
    assert records[0]["usage_status"] == "OVER_LIMIT"
    assert records[0]["utilization_pct"] == 120.0


def test_metering_summary(metering_service):
    summary = metering_service.get_metering_summary()

    assert summary["total_customers"] == 2
    assert summary["total_api_calls"] == 1300
    assert summary["total_usage_units"] == 3250
    assert summary["total_included_calls"] == 1500
    assert summary["total_overage_calls"] == 200
    assert summary["customers_over_limit"] == 1
    assert summary["customers_within_limit"] == 1
    assert summary["average_utilization_pct"] == 86.67


def test_unknown_customer_returns_empty_list(metering_service):
    records = metering_service.get_customer_metering(
        "UNKNOWN"
    )

    assert records == []


def test_missing_warehouse_raises_error(tmp_path):
    missing_path = tmp_path / "missing.duckdb"

    with pytest.raises(FileNotFoundError):
        UsageMeteringService(missing_path)
