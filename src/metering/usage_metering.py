"""MeterGuard customer-level API usage metering service."""

from pathlib import Path

import duckdb

from src.common.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_WAREHOUSE_PATH = (
    PROJECT_ROOT / "data" / "warehouse" / "meterguard.duckdb"
)

logger = get_logger(__name__)


class UsageMeteringService:
    """Retrieve customer usage and calculate plan utilization."""

    def __init__(self, warehouse_path=None):
        self.warehouse_path = Path(
            warehouse_path or DEFAULT_WAREHOUSE_PATH
        )

        if not self.warehouse_path.exists():
            raise FileNotFoundError(
                "MeterGuard warehouse not found: {}".format(
                    self.warehouse_path
                )
            )

    def _connect(self):
        """Open the warehouse in read-only mode."""

        return duckdb.connect(
            str(self.warehouse_path),
            read_only=True,
        )

    def get_customer_metering(self, customer_id=None):
        """Return usage and billing allowance details for customers."""

        query = """
            SELECT
                u.customer_id,
                u.customer_name,
                b.plan_name,
                b.tier,
                u.total_api_calls,
                u.total_usage_units,
                b.included_calls,
                b.overage_calls,
                b.subscription_fee_paise,
                b.overage_charge_paise,
                b.total_invoice_paise,
                b.total_invoice_inr
            FROM vw_customer_usage AS u
            INNER JOIN vw_customer_billing AS b
                ON u.customer_id = b.customer_id
        """

        parameters = []

        if customer_id:
            query += " WHERE u.customer_id = ?"
            parameters.append(customer_id)

        query += " ORDER BY u.customer_id"

        with self._connect() as connection:
            cursor = connection.execute(query, parameters)
            columns = [
                description[0]
                for description in cursor.description
            ]
            rows = cursor.fetchall()

        results = []

        for row in rows:
            record = dict(zip(columns, row))

            total_api_calls = int(
                record["total_api_calls"] or 0
            )
            included_calls = int(
                record["included_calls"] or 0
            )
            usage_units = int(
                record["total_usage_units"] or 0
            )

            overage_calls = max(
                total_api_calls - included_calls,
                0,
            )

            utilization_pct = (
                round(
                    total_api_calls / included_calls * 100,
                    2,
                )
                if included_calls > 0
                else 0.0
            )

            record["overage_calls"] = int(
                record["overage_calls"] or 0
            )
            record["calculated_overage_calls"] = overage_calls
            record["utilization_pct"] = utilization_pct
            record["usage_status"] = (
                "OVER_LIMIT"
                if overage_calls > 0
                else "WITHIN_LIMIT"
            )
            record["total_api_calls"] = total_api_calls
            record["total_usage_units"] = usage_units
            record["included_calls"] = included_calls

            results.append(record)

        logger.info(
            "Customer metering retrieved: customers=%s",
            len(results),
        )

        return results

    def get_metering_summary(self):
        """Return overall usage metering statistics."""

        customers = self.get_customer_metering()

        total_customers = len(customers)
        total_api_calls = sum(
            item["total_api_calls"] for item in customers
        )
        total_usage_units = sum(
            item["total_usage_units"] for item in customers
        )
        total_included_calls = sum(
            item["included_calls"] for item in customers
        )
        total_overage_calls = sum(
            item["calculated_overage_calls"]
            for item in customers
        )

        customers_over_limit = sum(
            1
            for item in customers
            if item["usage_status"] == "OVER_LIMIT"
        )

        average_utilization_pct = (
            round(
                total_api_calls / total_included_calls * 100,
                2,
            )
            if total_included_calls > 0
            else 0.0
        )

        summary = {
            "total_customers": total_customers,
            "total_api_calls": total_api_calls,
            "total_usage_units": total_usage_units,
            "total_included_calls": total_included_calls,
            "total_overage_calls": total_overage_calls,
            "customers_over_limit": customers_over_limit,
            "customers_within_limit": (
                total_customers - customers_over_limit
            ),
            "average_utilization_pct": average_utilization_pct,
        }

        logger.info(
            "Usage metering summary: customers=%s api_calls=%s "
            "overage_calls=%s",
            total_customers,
            total_api_calls,
            total_overage_calls,
        )

        return summary


def main():
    """Run the customer usage metering report."""

    import json

    service = UsageMeteringService()

    print("\n" + "=" * 60)
    print("       METERGUARD USAGE METERING")
    print("=" * 60)

    print("\nMETERING SUMMARY")
    print(json.dumps(service.get_metering_summary(), indent=4))

    print("\nCUSTOMER METERING SAMPLE")
    print(
        json.dumps(
            service.get_customer_metering()[:5],
            indent=4,
        )
    )


if __name__ == "__main__":
    main()
