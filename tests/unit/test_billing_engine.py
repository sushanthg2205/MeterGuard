
"""Unit tests for the MeterGuard billing engine."""

import duckdb
import pytest

from src.billing.billing_engine import BillingEngine


@pytest.fixture
def test_environment(tmp_path):
    """Create isolated DuckDB and SQLite databases."""

    warehouse_path = tmp_path / "test_warehouse.duckdb"
    invoice_db_path = tmp_path / "test_invoices.db"

    connection = duckdb.connect(str(warehouse_path))

    connection.execute(
        """
        CREATE TABLE vw_customer_billing (
            customer_id VARCHAR,
            customer_name VARCHAR,
            plan_name VARCHAR,
            tier VARCHAR,
            total_api_calls BIGINT,
            included_calls BIGINT,
            overage_calls BIGINT,
            subscription_fee_paise BIGINT,
            overage_charge_paise BIGINT,
            total_invoice_paise BIGINT,
            total_invoice_inr DOUBLE,
            currency VARCHAR
        )
        """
    )

    connection.execute(
        """
        INSERT INTO vw_customer_billing VALUES
        (
            'CUST001', 'Test Customer 1', 'Starter', 'BASIC',
            100, 1000, 0, 10000, 0, 10000, 100.0, 'INR'
        ),
        (
            'CUST002', 'Test Customer 2', 'Business', 'PRO',
            500, 1000, 0, 25000, 0, 25000, 250.0, 'INR'
        )
        """
    )

    connection.close()

    engine = BillingEngine(
        invoice_db_path=invoice_db_path,
        warehouse_path=warehouse_path
    )

    return engine


def test_invoice_generation(test_environment):
    """Verify invoices are generated for all customers."""

    engine = test_environment

    report = engine.generate_invoices("2026-12")

    assert report["invoices_created"] == 2
    assert report["invoices_skipped"] == 0
    assert report["invoice_errors"] == 0

    invoices = engine.get_invoices("2026-12")

    assert len(invoices) == 2


def test_billing_idempotency(test_environment):
    """Verify rerunning billing does not duplicate invoices."""

    engine = test_environment

    first_run = engine.generate_invoices("2026-12")
    second_run = engine.generate_invoices("2026-12")

    assert first_run["invoices_created"] == 2
    assert second_run["invoices_created"] == 0
    assert second_run["invoices_skipped"] == 2

    assert len(engine.get_invoices("2026-12")) == 2


def test_invoice_summary(test_environment):
    """Verify invoice totals."""

    engine = test_environment

    engine.generate_invoices("2026-12")

    summary = engine.get_invoice_summary("2026-12")

    assert summary["total_invoices"] == 2
    assert summary["total_revenue_paise"] == 35000
    assert summary["overage_revenue_paise"] == 0


def test_invalid_billing_period(test_environment):
    """Verify invalid billing periods are rejected."""

    engine = test_environment

    with pytest.raises(ValueError):
        engine.generate_invoices("2026-13")


def test_empty_billing_period(test_environment):
    """Verify empty billing periods are rejected."""

    engine = test_environment

    with pytest.raises(ValueError):
        engine.generate_invoices("")
