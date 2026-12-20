
"""MeterGuard billing integrity and reconciliation."""

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from config.settings import settings
from src.common.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]
INVOICE_DB_PATH = PROJECT_ROOT / "data" / "billing" / "invoices.db"
REPORT_DIR = PROJECT_ROOT / "data" / "audit"

logger = get_logger(__name__)


class BillingReconciler:
    """Compare warehouse billing with generated invoices."""

    def __init__(
        self,
        invoice_db_path=None,
        warehouse_path=None,
        report_dir=None
    ):
        self.invoice_db_path = Path(
            invoice_db_path or INVOICE_DB_PATH
        )
        self.warehouse_path = Path(
            warehouse_path or settings.WAREHOUSE_PATH
        )
        self.report_dir = Path(report_dir or REPORT_DIR)

        if not self.invoice_db_path.exists():
            raise FileNotFoundError(
                "Invoice database not found: {}".format(
                    self.invoice_db_path
                )
            )

        if not self.warehouse_path.exists():
            raise FileNotFoundError(
                "DuckDB warehouse not found: {}".format(
                    self.warehouse_path
                )
            )

    def _get_source_records(self):
        """Read expected billing records from DuckDB."""

        connection = duckdb.connect(
            str(self.warehouse_path),
            read_only=True
        )

        try:
            rows = connection.execute(
                """
                SELECT
                    customer_id,
                    total_api_calls,
                    total_invoice_paise,
                    overage_charge_paise
                FROM vw_customer_billing
                ORDER BY customer_id
                """
            ).fetchall()

            return {
                row[0]: {
                    "total_api_calls": int(row[1] or 0),
                    "total_invoice_paise": int(row[2] or 0),
                    "overage_charge_paise": int(row[3] or 0)
                }
                for row in rows
            }

        finally:
            connection.close()

    def _get_invoice_records(self, billing_period):
        """Read generated invoices from SQLite."""

        with sqlite3.connect(
            str(self.invoice_db_path)
        ) as connection:

            rows = connection.execute(
                """
                SELECT
                    customer_id,
                    invoice_id,
                    total_api_calls,
                    total_invoice_paise,
                    overage_charge_paise
                FROM invoices
                WHERE billing_period = ?
                ORDER BY customer_id
                """,
                (billing_period,)
            ).fetchall()

        return rows

    def reconcile(self, billing_period):
        """Perform customer-level and revenue reconciliation."""

        source_records = self._get_source_records()
        invoice_records = self._get_invoice_records(
            billing_period
        )

        invoice_counts = {}
        invoice_by_customer = {}

        for row in invoice_records:
            customer_id = row[0]

            invoice_counts[customer_id] = (
                invoice_counts.get(customer_id, 0) + 1
            )

            invoice_by_customer[customer_id] = {
                "invoice_id": row[1],
                "total_api_calls": int(row[2] or 0),
                "total_invoice_paise": int(row[3] or 0),
                "overage_charge_paise": int(row[4] or 0)
            }

        missing_invoices = []
        duplicate_invoices = []
        amount_mismatches = []
        usage_mismatches = []
        unexpected_invoices = []

        for customer_id, source in source_records.items():

            if customer_id not in invoice_by_customer:
                missing_invoices.append(customer_id)
                continue

            if invoice_counts.get(customer_id, 0) > 1:
                duplicate_invoices.append(customer_id)

            invoice = invoice_by_customer[customer_id]

            if (
                source["total_invoice_paise"]
                != invoice["total_invoice_paise"]
            ):
                amount_mismatches.append(
                    {
                        "customer_id": customer_id,
                        "expected_paise": source[
                            "total_invoice_paise"
                        ],
                        "actual_paise": invoice[
                            "total_invoice_paise"
                        ]
                    }
                )

            if (
                source["total_api_calls"]
                != invoice["total_api_calls"]
            ):
                usage_mismatches.append(
                    {
                        "customer_id": customer_id,
                        "expected_calls": source["total_api_calls"],
                        "actual_calls": invoice["total_api_calls"]
                    }
                )

        for customer_id in invoice_by_customer:
            if customer_id not in source_records:
                unexpected_invoices.append(customer_id)

        source_revenue = sum(
            item["total_invoice_paise"]
            for item in source_records.values()
        )

        # Sum every invoice record, including duplicates.
        # This ensures duplicate invoices affect revenue correctly.
        invoice_revenue = sum(
            int(row[3] or 0)
            for row in invoice_records
        )

        revenue_difference = invoice_revenue - source_revenue

        total_checks = (
            len(missing_invoices)
            + len(duplicate_invoices)
            + len(amount_mismatches)
            + len(usage_mismatches)
            + len(unexpected_invoices)
        )

        status = "PASS" if total_checks == 0 else "FAIL"

        report = {
            "billing_period": billing_period,
            "reconciliation_status": status,
            "source_customers": len(source_records),
            "invoice_records": len(invoice_records),
            "unique_invoiced_customers": len(invoice_by_customer),
            "missing_invoices": missing_invoices,
            "duplicate_invoices": duplicate_invoices,
            "amount_mismatches": amount_mismatches,
            "usage_mismatches": usage_mismatches,
            "unexpected_invoices": unexpected_invoices,
            "source_revenue_paise": source_revenue,
            "invoice_revenue_paise": invoice_revenue,
            "revenue_difference_paise": revenue_difference,
            "source_revenue_inr": source_revenue / 100.0,
            "invoice_revenue_inr": invoice_revenue / 100.0,
            "reconciled_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

        self.report_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        report_path = (
            self.report_dir
            / "billing_reconciliation_{}.json".format(
                billing_period
            )
        )

        with report_path.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        logger.info(
            "Billing reconciliation status: %s",
            status
        )
        logger.info(
            "Revenue difference: %s paise",
            revenue_difference
        )
        logger.info(
            "Missing=%s Duplicate=%s Amount mismatches=%s",
            len(missing_invoices),
            len(duplicate_invoices),
            len(amount_mismatches)
        )

        return report


def main():
    """Run billing reconciliation."""

    reconciler = BillingReconciler()
    billing_period = "2026-12"

    print("\n" + "=" * 60)
    print("       METERGUARD BILLING INTEGRITY CHECK")
    print("=" * 60)

    report = reconciler.reconcile(billing_period)

    print(json.dumps(report, indent=4))
    print("\nRECONCILIATION STATUS:", report["reconciliation_status"])
    print("\nREPORT SAVED TO:")
    print(
        "data/audit/billing_reconciliation_{}.json".format(
            billing_period
        )
    )


if __name__ == "__main__":
    main()
