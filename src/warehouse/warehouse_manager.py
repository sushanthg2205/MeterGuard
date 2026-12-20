"""MeterGuard local analytics warehouse using DuckDB."""

from pathlib import Path

import duckdb


PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_PATH = PROJECT_ROOT / "data" / "gold"
WAREHOUSE_PATH = (
    PROJECT_ROOT / "data" / "warehouse" / "meterguard.duckdb"
)

DATASETS = [
    "customer_usage_summary",
    "daily_usage_metrics",
    "endpoint_performance",
    "customer_billing",
    "plan_revenue_summary",
    "billing_reconciliation",
]


class WarehouseManager:
    """Manage MeterGuard's DuckDB analytics warehouse."""

    def __init__(self):
        WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)

        self.connection = duckdb.connect(str(WAREHOUSE_PATH))

    def load_gold_tables(self):
        """Load Gold Parquet datasets into DuckDB tables."""

        print("\nLOADING GOLD DATASETS INTO DUCKDB")
        print("=" * 55)

        for dataset in DATASETS:
            parquet_path = GOLD_PATH / dataset

            if not parquet_path.exists():
                raise FileNotFoundError(
                    f"Gold dataset not found: {parquet_path}"
                )

            parquet_files = sorted(
                str(path)
                for path in parquet_path.rglob("*.parquet")
            )

            if not parquet_files:
                raise FileNotFoundError(
                    f"No Parquet files found in {parquet_path}"
                )

            escaped_files = [
                "'" + path.replace("\\", "/").replace("'", "''") + "'"
                for path in parquet_files
            ]

            file_list = "[" + ", ".join(escaped_files) + "]"

            self.connection.execute(
                f"""
                CREATE OR REPLACE TABLE {dataset} AS
                SELECT *
                FROM read_parquet({file_list})
                """
            )

            count = self.connection.execute(
                f"SELECT COUNT(*) FROM {dataset}"
            ).fetchone()[0]

            print(f"{dataset}: {count:,} records")

    def create_analytics_views(self):
        """Create business-facing SQL views."""

        print("\nCREATING ANALYTICS VIEWS")
        print("=" * 55)

        views = {
            "vw_customer_usage": """
                SELECT
                    customer_id,
                    customer_name,
                    company_type,
                    plan_id,
                    total_api_calls,
                    total_usage_units,
                    unique_endpoints_used,
                    avg_response_time_ms,
                    error_calls,
                    error_rate_pct
                FROM customer_usage_summary
            """,

            "vw_daily_usage": """
                SELECT
                    usage_date,
                    total_api_calls,
                    total_usage_units,
                    active_customers,
                    active_endpoints,
                    avg_response_time_ms,
                    error_calls,
                    error_rate_pct,
                    success_rate_pct
                FROM daily_usage_metrics
                ORDER BY usage_date
            """,

            "vw_endpoint_performance": """
                SELECT
                    endpoint_id,
                    api_name,
                    http_method,
                    total_api_calls,
                    total_usage_units,
                    avg_response_time_ms,
                    max_response_time_ms,
                    error_calls,
                    server_error_calls,
                    error_rate_pct
                FROM endpoint_performance
            """,

            "vw_customer_billing": """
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
                FROM customer_billing
            """,

            "vw_plan_revenue": """
                SELECT
                    plan_id,
                    plan_name,
                    tier,
                    customer_count,
                    total_api_calls,
                    subscription_revenue_paise,
                    overage_revenue_paise,
                    total_revenue_paise,
                    total_revenue_inr
                FROM plan_revenue_summary
            """,

            "vw_billing_integrity": """
                SELECT
                    silver_api_calls,
                    billed_api_calls,
                    unreconciled_api_calls,
                    billed_usage_units,
                    billed_customers,
                    total_invoice_paise,
                    total_overage_paise,
                    reconciliation_status
                FROM billing_reconciliation
            """,
        }

        for view_name, query in views.items():
            self.connection.execute(
                f"CREATE OR REPLACE VIEW {view_name} AS {query}"
            )
            print(f"Created view: {view_name}")

    def run_quality_checks(self):
        """Run warehouse-level integrity checks."""

        print("\nWAREHOUSE QUALITY CHECKS")
        print("=" * 55)

        checks = {}

        checks["customer_usage_summary"] = (
            self.connection.execute(
                "SELECT COUNT(*) FROM customer_usage_summary"
            ).fetchone()[0] == 915
        )

        checks["daily_usage_metrics"] = (
            self.connection.execute(
                "SELECT COUNT(*) FROM daily_usage_metrics"
            ).fetchone()[0] == 31
        )

        checks["endpoint_performance"] = (
            self.connection.execute(
                "SELECT COUNT(*) FROM endpoint_performance"
            ).fetchone()[0] == 50
        )

        checks["customer_billing"] = (
            self.connection.execute(
                "SELECT COUNT(*) FROM customer_billing"
            ).fetchone()[0] == 915
        )

        checks["plan_revenue_summary"] = (
            self.connection.execute(
                "SELECT COUNT(*) FROM plan_revenue_summary"
            ).fetchone()[0] == 20
        )

        checks["billing_reconciliation"] = (
            self.connection.execute(
                """
                SELECT reconciliation_status = 'PASS'
                FROM billing_reconciliation
                """
            ).fetchone()[0]
        )

        for check_name, passed in checks.items():
            status = "PASS" if passed else "FAIL"
            print(f"{check_name}: {status}")

        return all(checks.values())

    def show_business_summary(self):
        """Display warehouse business metrics."""

        print("\nMETERGUARD BUSINESS SUMMARY")
        print("=" * 55)

        self.connection.sql(
            """
            SELECT
                COUNT(*) AS customers,
                SUM(b.total_api_calls) AS total_api_calls,
                SUM(u.total_usage_units) AS total_usage_units,
                ROUND(SUM(b.total_invoice_paise) / 100.0, 2)
                    AS total_revenue_inr,
                ROUND(SUM(b.overage_charge_paise) / 100.0, 2)
                    AS overage_revenue_inr
            FROM vw_customer_billing b
            JOIN vw_customer_usage u USING (customer_id)
            """
        ).show()

        print("\nPLAN REVENUE")
        self.connection.sql(
            """
            SELECT
                plan_name,
                customer_count,
                ROUND(total_revenue_inr, 2) AS revenue_inr
            FROM vw_plan_revenue
            ORDER BY revenue_inr DESC
            """
        ).show()

        print("\nBILLING RECONCILIATION")
        self.connection.sql(
            "SELECT * FROM vw_billing_integrity"
        ).show()

    def close(self):
        """Close the DuckDB connection."""

        self.connection.close()

    def run(self):
        """Execute the complete warehouse pipeline."""

        try:
            print("\nSTARTING METERGUARD WAREHOUSE")
            print(f"Database: {WAREHOUSE_PATH}")

            self.load_gold_tables()
            self.create_analytics_views()

            passed = self.run_quality_checks()

            self.show_business_summary()

            if not passed:
                raise RuntimeError(
                    "One or more warehouse quality checks failed."
                )

            print("\nMETERGUARD WAREHOUSE COMPLETED SUCCESSFULLY")

        finally:
            self.close()


def main():
    manager = WarehouseManager()
    manager.run()


if __name__ == "__main__":
    main()
