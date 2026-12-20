
"""Unit tests for MeterGuard billing reconciliation."""

import sqlite3

import duckdb
import pytest

from src.integrity.billing_reconciler import BillingReconciler


@pytest.fixture
def reconciliation_environment(tmp_path):
    """Create isolated source and invoice databases."""

    warehouse_path = tmp_path / "test_warehouse.duckdb"
    invoice_db_path = tmp_path / "test_invoices.db"
    report_dir = tmp_path / "reports"

    # Create source billing records.
    connection = duckdb.connect(str(warehouse_path))

    connection.execute(
        """
        CREATE TABLE vw_customer_billing (
            customer_id VARCHAR,
            total_api_calls BIGINT,
            total_invoice_paise BIGINT,
            overage_charge_paise BIGINT
        )
        """
    )

    connection.execute(
        """
        INSERT INTO vw_customer_billing VALUES
        ('CUST001', 100, 10000, 0),
        ('CUST002', 500, 25000, 0)
        """
    )

    connection.close()

    # Create invoice database.
    with sqlite3.connect(str(invoice_db_path)) as connection:
        connection.execute(
            """
            CREATE TABLE invoices (
                invoice_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                billing_period TEXT NOT NULL,
                total_api_calls INTEGER,
                total_invoice_paise INTEGER,
                overage_charge_paise INTEGER
            )
            """
        )

        connection.executemany(
            """
            INSERT INTO invoices VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                ("INV001", "CUST001", "2026-12", 100, 10000, 0),
                ("INV002", "CUST002", "2026-12", 500, 25000, 0)
            ]
        )

    reconciler = BillingReconciler(
        invoice_db_path=invoice_db_path,
        warehouse_path=warehouse_path,
        report_dir=report_dir
    )

    return reconciler, invoice_db_path, report_dir


def test_successful_reconciliation(reconciliation_environment):
    """Verify matching source and invoice records pass."""

    reconciler, _, _ = reconciliation_environment

    report = reconciler.reconcile("2026-12")

    assert report["reconciliation_status"] == "PASS"
    assert report["source_customers"] == 2
    assert report["invoice_records"] == 2
    assert report["missing_invoices"] == []
    assert report["amount_mismatches"] == []
    assert report["usage_mismatches"] == []
    assert report["revenue_difference_paise"] == 0


def test_missing_invoice_detection(reconciliation_environment):
    """Verify missing invoices are detected."""

    reconciler, invoice_db_path, _ = reconciliation_environment

    with sqlite3.connect(str(invoice_db_path)) as connection:
        connection.execute(
            "DELETE FROM invoices WHERE customer_id = ?",
            ("CUST002",)
        )

    report = reconciler.reconcile("2026-12")

    assert report["reconciliation_status"] == "FAIL"
    assert report["missing_invoices"] == ["CUST002"]


def test_amount_mismatch_detection(reconciliation_environment):
    """Verify incorrect invoice amounts are detected."""

    reconciler, invoice_db_path, _ = reconciliation_environment

    with sqlite3.connect(str(invoice_db_path)) as connection:
        connection.execute(
            """
            UPDATE invoices
            SET total_invoice_paise = total_invoice_paise + 100
            WHERE customer_id = ?
            """,
            ("CUST001",)
        )

    report = reconciler.reconcile("2026-12")

    assert report["reconciliation_status"] == "FAIL"
    assert len(report["amount_mismatches"]) == 1
    assert report["revenue_difference_paise"] == 100


def test_usage_mismatch_detection(reconciliation_environment):
    """Verify incorrect API call counts are detected."""

    reconciler, invoice_db_path, _ = reconciliation_environment

    with sqlite3.connect(str(invoice_db_path)) as connection:
        connection.execute(
            """
            UPDATE invoices
            SET total_api_calls = total_api_calls + 10
            WHERE customer_id = ?
            """,
            ("CUST001",)
        )

    report = reconciler.reconcile("2026-12")

    assert report["reconciliation_status"] == "FAIL"
    assert len(report["usage_mismatches"]) == 1


def test_unexpected_invoice_detection(reconciliation_environment):
    """Verify invoices for unknown customers are detected."""

    reconciler, invoice_db_path, _ = reconciliation_environment

    with sqlite3.connect(str(invoice_db_path)) as connection:
        connection.execute(
            """
            INSERT INTO invoices VALUES (?, ?, ?, ?, ?, ?)
            """,
            ("INV003", "CUST999", "2026-12", 50, 5000, 0)
        )

    report = reconciler.reconcile("2026-12")

    assert report["reconciliation_status"] == "FAIL"
    assert report["unexpected_invoices"] == ["CUST999"]


def test_reconciliation_report_saved(reconciliation_environment):
    """Verify reconciliation report is written to disk."""

    reconciler, _, report_dir = reconciliation_environment

    reconciler.reconcile("2026-12")

    report_path = report_dir / "billing_reconciliation_2026-12.json"

    assert report_path.exists()


def test_duplicate_invoice_detection(reconciliation_environment):
    """Verify duplicate customer invoices are detected."""

    reconciler, invoice_db_path, _ = reconciliation_environment

    # Remove the unique invoice ID constraint from the test table
    # by rebuilding the table with duplicate records allowed.
    with sqlite3.connect(str(invoice_db_path)) as connection:
        connection.execute(
            """
            CREATE TABLE duplicate_invoices (
                invoice_id TEXT,
                customer_id TEXT,
                billing_period TEXT,
                total_api_calls INTEGER,
                total_invoice_paise INTEGER,
                overage_charge_paise INTEGER
            )
            """
        )

        connection.execute(
            """
            INSERT INTO duplicate_invoices
            SELECT * FROM invoices
            """
        )

        connection.execute("DROP TABLE invoices")
        connection.execute(
            "ALTER TABLE duplicate_invoices RENAME TO invoices"
        )

        connection.execute(
            """
            INSERT INTO invoices VALUES
            ('INV004', 'CUST001', '2026-12', 100, 10000, 0)
            """
        )

    report = reconciler.reconcile("2026-12")

    assert report["reconciliation_status"] == "FAIL"
    assert report["duplicate_invoices"] == ["CUST001"]
    assert report["invoice_records"] == 3
    assert report["invoice_revenue_paise"] == 45000
