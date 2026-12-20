
"""MeterGuard invoice generation and idempotent billing engine."""

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from config.settings import settings
from src.common.logger import get_logger
from src.common.utils import generate_id


PROJECT_ROOT = Path(__file__).resolve().parents[2]
INVOICE_DB_PATH = PROJECT_ROOT / "data" / "billing" / "invoices.db"

logger = get_logger(__name__)


class BillingEngine:
    """Generate and persist customer invoices without duplicates."""

    def __init__(self, invoice_db_path=None, warehouse_path=None):
        self.invoice_db_path = Path(
            invoice_db_path or INVOICE_DB_PATH
        )
        self.warehouse_path = Path(
            warehouse_path or settings.WAREHOUSE_PATH
        )

        self.invoice_db_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )
        self._initialize_database()

    def _initialize_database(self):
        """Create the persistent invoice table."""

        with sqlite3.connect(str(self.invoice_db_path)) as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS invoices (
                    invoice_id TEXT PRIMARY KEY,
                    customer_id TEXT NOT NULL,
                    customer_name TEXT,
                    plan_name TEXT,
                    tier TEXT,
                    billing_period TEXT NOT NULL,
                    total_api_calls INTEGER,
                    included_calls INTEGER,
                    overage_calls INTEGER,
                    subscription_fee_paise INTEGER,
                    overage_charge_paise INTEGER,
                    total_invoice_paise INTEGER,
                    total_invoice_inr REAL,
                    currency TEXT,
                    invoice_status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(customer_id, billing_period)
                )
                """
            )
            connection.commit()

        logger.info(
            "Invoice database initialized: %s",
            self.invoice_db_path
        )

    def _read_customer_billing(self):
        """Read calculated billing records from DuckDB."""

        if not self.warehouse_path.exists():
            raise FileNotFoundError(
                "DuckDB warehouse not found: {}".format(
                    self.warehouse_path
                )
            )

        connection = duckdb.connect(
            str(self.warehouse_path),
            read_only=True
        )

        try:
            records = connection.execute(
                """
                SELECT
                    customer_id,
                    customer_name,
                    plan_name,
                    tier,
                    total_api_calls,
                    included_calls,
                    overage_calls,
                    subscription_fee_paise,
                    overage_charge_paise,
                    total_invoice_paise,
                    total_invoice_inr,
                    currency
                FROM vw_customer_billing
                ORDER BY customer_id
                """
            ).fetchdf()

            return records.to_dict(orient="records")

        finally:
            connection.close()

    def generate_invoices(self, billing_period):
        """Generate invoices for a billing period."""

        if not billing_period or len(billing_period) != 7:
            raise ValueError(
                "Billing period must use YYYY-MM format."
            )

        try:
            datetime.strptime(billing_period, "%Y-%m")
        except ValueError as exc:
            raise ValueError(
                "Invalid billing period: {}".format(billing_period)
            ) from exc

        records = self._read_customer_billing()

        created_count = 0
        skipped_count = 0
        errors = []

        with sqlite3.connect(str(self.invoice_db_path)) as connection:

            for record in records:
                try:
                    customer_id = record["customer_id"]

                    cursor = connection.execute(
                        """
                        SELECT invoice_id
                        FROM invoices
                        WHERE customer_id = ?
                          AND billing_period = ?
                        """,
                        (customer_id, billing_period)
                    )

                    if cursor.fetchone():
                        skipped_count += 1
                        continue

                    invoice_id = generate_id("INV")

                    total_paise = int(
                        record["total_invoice_paise"] or 0
                    )

                    invoice = (
                        invoice_id,
                        customer_id,
                        record["customer_name"],
                        record["plan_name"],
                        record["tier"],
                        billing_period,
                        int(record["total_api_calls"] or 0),
                        int(record["included_calls"] or 0),
                        int(record["overage_calls"] or 0),
                        int(record["subscription_fee_paise"] or 0),
                        int(record["overage_charge_paise"] or 0),
                        total_paise,
                        total_paise / 100.0,
                        record["currency"] or settings.BILLING_CURRENCY,
                        "GENERATED",
                        datetime.now(timezone.utc).isoformat()
                    )

                    connection.execute(
                        """
                        INSERT INTO invoices (
                            invoice_id,
                            customer_id,
                            customer_name,
                            plan_name,
                            tier,
                            billing_period,
                            total_api_calls,
                            included_calls,
                            overage_calls,
                            subscription_fee_paise,
                            overage_charge_paise,
                            total_invoice_paise,
                            total_invoice_inr,
                            currency,
                            invoice_status,
                            created_at
                        )
                        VALUES (
                            ?, ?, ?, ?, ?, ?, ?, ?, ?,
                            ?, ?, ?, ?, ?, ?, ?
                        )
                        """,
                        invoice
                    )

                    created_count += 1

                except Exception as exc:
                    errors.append(
                        {
                            "customer_id": record.get("customer_id"),
                            "error": str(exc)
                        }
                    )

                    logger.exception(
                        "Invoice generation failed for customer %s",
                        record.get("customer_id")
                    )

            connection.commit()

        report = {
            "billing_period": billing_period,
            "source_customer_records": len(records),
            "invoices_created": created_count,
            "invoices_skipped": skipped_count,
            "invoice_errors": len(errors),
            "total_processed": (
                created_count + skipped_count + len(errors)
            ),
            "errors": errors
        }

        logger.info(
            "Billing completed: created=%s skipped=%s errors=%s",
            created_count,
            skipped_count,
            len(errors)
        )

        return report

    def get_invoice_summary(self, billing_period):
        """Return invoice totals for a billing period."""

        with sqlite3.connect(str(self.invoice_db_path)) as connection:
            connection.row_factory = sqlite3.Row

            row = connection.execute(
                """
                SELECT
                    COUNT(*) AS total_invoices,
                    SUM(total_invoice_paise) AS total_revenue_paise,
                    SUM(total_invoice_inr) AS total_revenue_inr,
                    SUM(overage_charge_paise) AS overage_revenue_paise
                FROM invoices
                WHERE billing_period = ?
                """,
                (billing_period,)
            ).fetchone()

            return dict(row)

    def get_invoices(self, billing_period):
        """Retrieve all invoices for a billing period."""

        with sqlite3.connect(str(self.invoice_db_path)) as connection:
            connection.row_factory = sqlite3.Row

            rows = connection.execute(
                """
                SELECT *
                FROM invoices
                WHERE billing_period = ?
                ORDER BY customer_id
                """,
                (billing_period,)
            ).fetchall()

            return [dict(row) for row in rows]


def main():
    """Run the local billing engine."""

    engine = BillingEngine()
    billing_period = "2026-12"

    print("\n" + "=" * 60)
    print("             METERGUARD BILLING ENGINE")
    print("=" * 60)

    report = engine.generate_invoices(billing_period)

    print("\nBILLING EXECUTION REPORT")
    print(json.dumps(report, indent=4))

    summary = engine.get_invoice_summary(billing_period)

    print("\nINVOICE SUMMARY")
    print(json.dumps(summary, indent=4))

    print("\nBILLING ENGINE COMPLETED")


if __name__ == "__main__":
    main()
