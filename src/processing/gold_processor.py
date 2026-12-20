"""Build MeterGuard Gold analytics and billing datasets."""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_PATH = PROJECT_ROOT / "data/silver/usage_events"
CUSTOMERS_PATH = PROJECT_ROOT / "data/raw/customers.jsonl"
PLANS_PATH = PROJECT_ROOT / "data/raw/subscription_plans.jsonl"
GOLD_PATH = PROJECT_ROOT / "data/gold"


class GoldDataProcessor:
    """Create analytics and billing datasets from Silver data."""

    def __init__(self):
        self.spark = (
            SparkSession.builder
            .appName("MeterGuardGoldProcessing")
            .master("local[*]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate()
        )

        self.spark.sparkContext.setLogLevel("WARN")

    def read_inputs(self):
        """Read Silver usage events and reference datasets."""

        print("Reading Silver usage events...")

        self.events = self.spark.read.parquet(str(SILVER_PATH))

        print("Reading customer reference data...")

        self.customers = (
            self.spark.read
            .json(str(CUSTOMERS_PATH))
            .filter(F.col("account_status") == "ACTIVE")
        )

        print("Reading subscription plan data...")

        self.plans = (
            self.spark.read
            .json(str(PLANS_PATH))
            .filter(F.col("is_active"))
        )

        self.events = self.events.withColumn(
            "usage_date",
            F.to_date("event_timestamp"),
        ).withColumn(
            "usage_month",
            F.date_format("event_timestamp", "yyyy-MM"),
        )

        return self

    def build_customer_usage_summary(self):
        """Aggregate API usage and performance by customer."""

        usage = (
            self.events
            .groupBy("customer_id")
            .agg(
                F.count("*").alias("total_api_calls"),
                F.sum("usage_units").alias("total_usage_units"),
                F.countDistinct("endpoint_id").alias(
                    "unique_endpoints_used"
                ),
                F.avg("response_time_ms").alias(
                    "avg_response_time_ms"
                ),
                F.max("response_time_ms").alias(
                    "max_response_time_ms"
                ),
                F.sum(
                    F.when(F.col("http_status") >= 400, 1).otherwise(0)
                ).alias("error_calls"),
                F.min("event_timestamp").alias("first_usage_at"),
                F.max("event_timestamp").alias("last_usage_at"),
            )
        )

        result = (
            self.customers
            .join(usage, "customer_id", "left")
            .fillna(
                {
                    "total_api_calls": 0,
                    "total_usage_units": 0,
                    "unique_endpoints_used": 0,
                    "error_calls": 0,
                }
            )
            .withColumn(
                "error_rate_pct",
                F.when(
                    F.col("total_api_calls") > 0,
                    F.round(
                        F.col("error_calls")
                        / F.col("total_api_calls") * 100,
                        2,
                    ),
                ).otherwise(F.lit(0.0)),
            )
        )

        self.write_gold(result, "customer_usage_summary")
        return result

    def build_daily_usage_metrics(self):
        """Aggregate usage and API performance by calendar date."""

        result = (
            self.events
            .groupBy("usage_date")
            .agg(
                F.count("*").alias("total_api_calls"),
                F.sum("usage_units").alias("total_usage_units"),
                F.countDistinct("customer_id").alias(
                    "active_customers"
                ),
                F.countDistinct("endpoint_id").alias(
                    "active_endpoints"
                ),
                F.avg("response_time_ms").alias(
                    "avg_response_time_ms"
                ),
                F.sum(
                    F.when(F.col("http_status") >= 400, 1).otherwise(0)
                ).alias("error_calls"),
                F.sum(
                    F.when(F.col("http_status") < 400, 1).otherwise(0)
                ).alias("successful_calls"),
            )
            .withColumn(
                "error_rate_pct",
                F.round(
                    F.col("error_calls")
                    / F.col("total_api_calls") * 100,
                    2,
                ),
            )
            .withColumn(
                "success_rate_pct",
                F.round(
                    F.col("successful_calls")
                    / F.col("total_api_calls") * 100,
                    2,
                ),
            )
            .orderBy("usage_date")
        )

        self.write_gold(result, "daily_usage_metrics")
        return result

    def build_endpoint_performance(self):
        """Calculate API endpoint performance metrics."""

        result = (
            self.events
            .groupBy("endpoint_id", "api_name", "http_method")
            .agg(
                F.count("*").alias("total_api_calls"),
                F.sum("usage_units").alias("total_usage_units"),
                F.avg("response_time_ms").alias(
                    "avg_response_time_ms"
                ),
                F.max("response_time_ms").alias(
                    "max_response_time_ms"
                ),
                F.sum(
                    F.when(F.col("http_status") >= 400, 1).otherwise(0)
                ).alias("error_calls"),
                F.sum(
                    F.when(F.col("http_status") >= 500, 1).otherwise(0)
                ).alias("server_error_calls"),
            )
            .withColumn(
                "error_rate_pct",
                F.round(
                    F.col("error_calls")
                    / F.col("total_api_calls") * 100,
                    2,
                ),
            )
            .orderBy(F.desc("total_api_calls"))
        )

        self.write_gold(result, "endpoint_performance")
        return result

    def build_customer_billing(self):
        """Calculate one simulated billing-cycle invoice per active customer."""

        usage = (
            self.events
            .groupBy("customer_id", "plan_id")
            .agg(
                F.count("*").alias("total_api_calls"),
                F.sum("usage_units").alias("total_usage_units"),
            )
        )

        billing = (
            self.customers.alias("c")
            .join(
                self.plans.alias("p"),
                F.col("c.plan_id") == F.col("p.plan_id"),
                "inner",
            )
            .join(
                usage.alias("u"),
                (F.col("c.customer_id") == F.col("u.customer_id"))
                & (F.col("c.plan_id") == F.col("u.plan_id")),
                "left",
            )
            .select(
                F.col("c.customer_id"),
                F.col("c.customer_name"),
                F.col("c.company_type"),
                F.col("c.plan_id"),
                F.col("p.plan_name"),
                F.col("p.tier"),
                F.col("p.monthly_fee_paise").cast("long"),
                F.col("p.included_calls").cast("long"),
                F.col(
                    "p.overage_price_per_1000_calls_paise"
                ).cast("long"),
                F.coalesce(
                    F.col("u.total_api_calls"),
                    F.lit(0),
                ).cast("long").alias("total_api_calls"),
                F.coalesce(
                    F.col("u.total_usage_units"),
                    F.lit(0),
                ).cast("long").alias("total_usage_units"),
                F.col("p.currency"),
            )
            .withColumn(
                "overage_calls",
                F.greatest(
                    F.col("total_api_calls") - F.col("included_calls"),
                    F.lit(0),
                ),
            )
            .withColumn(
                "overage_blocks",
                F.ceil(
                    F.col("overage_calls") / F.lit(1000.0)
                ).cast("long"),
            )
            .withColumn(
                "overage_charge_paise",
                F.col("overage_blocks")
                * F.col("overage_price_per_1000_calls_paise"),
            )
            .withColumn(
                "subscription_fee_paise",
                F.col("monthly_fee_paise"),
            )
            .withColumn(
                "total_invoice_paise",
                F.col("subscription_fee_paise")
                + F.col("overage_charge_paise"),
            )
            .withColumn(
                "total_invoice_inr",
                F.round(F.col("total_invoice_paise") / 100, 2),
            )
        )

        self.write_gold(billing, "customer_billing")
        return billing

    def build_plan_revenue_summary(self, billing):
        """Summarize invoice revenue by subscription plan."""

        result = (
            billing
            .groupBy("plan_id", "plan_name", "tier", "currency")
            .agg(
                F.countDistinct("customer_id").alias(
                    "customer_count"
                ),
                F.sum("total_api_calls").alias("total_api_calls"),
                F.sum("total_usage_units").alias(
                    "total_usage_units"
                ),
                F.sum("subscription_fee_paise").alias(
                    "subscription_revenue_paise"
                ),
                F.sum("overage_charge_paise").alias(
                    "overage_revenue_paise"
                ),
                F.sum("total_invoice_paise").alias(
                    "total_revenue_paise"
                ),
            )
            .withColumn(
                "total_revenue_inr",
                F.round(F.col("total_revenue_paise") / 100, 2),
            )
            .orderBy(F.desc("total_revenue_paise"))
        )

        self.write_gold(result, "plan_revenue_summary")
        return result

    def build_billing_reconciliation(self, billing):
        """Reconcile Silver usage with customer billing totals."""

        silver_calls = self.events.count()

        billed = billing.agg(
            F.sum("total_api_calls").alias("billed_api_calls"),
            F.sum("total_usage_units").alias("billed_usage_units"),
            F.sum("total_invoice_paise").alias("total_invoice_paise"),
            F.sum("overage_charge_paise").alias(
                "total_overage_paise"
            ),
            F.count("*").alias("billed_customers"),
        ).first()

        billed_calls = billed["billed_api_calls"] or 0

        reconciliation = self.spark.createDataFrame(
            [
                (
                    silver_calls,
                    billed_calls,
                    silver_calls - billed_calls,
                    billed["billed_usage_units"] or 0,
                    billed["billed_customers"] or 0,
                    billed["total_invoice_paise"] or 0,
                    billed["total_overage_paise"] or 0,
                    "PASS" if silver_calls == billed_calls else "FAIL",
                )
            ],
            [
                "silver_api_calls",
                "billed_api_calls",
                "unreconciled_api_calls",
                "billed_usage_units",
                "billed_customers",
                "total_invoice_paise",
                "total_overage_paise",
                "reconciliation_status",
            ],
        )

        self.write_gold(reconciliation, "billing_reconciliation")
        return reconciliation

    @staticmethod
    def write_gold(dataframe, dataset_name):
        """Write a Gold dataset as Parquet."""

        output_path = GOLD_PATH / dataset_name

        (
            dataframe.write
            .mode("overwrite")
            .parquet(str(output_path))
        )

        print(f"Gold dataset written: {output_path}")

    def run(self):
        """Execute the complete Gold processing pipeline."""

        try:
            print("\nStarting MeterGuard Gold processing...\n")

            self.read_inputs()

            customer_usage = self.build_customer_usage_summary()
            daily_usage = self.build_daily_usage_metrics()
            endpoint_performance = self.build_endpoint_performance()
            billing = self.build_customer_billing()
            plan_revenue = self.build_plan_revenue_summary(billing)
            reconciliation = self.build_billing_reconciliation(billing)

            print("\nGOLD PROCESSING SUMMARY")
            print("=" * 55)

            print(
                "Customer usage records:",
                customer_usage.count(),
            )
            print(
                "Daily usage records:",
                daily_usage.count(),
            )
            print(
                "Endpoint performance records:",
                endpoint_performance.count(),
            )
            print("Customer invoices:", billing.count())
            print("Plan revenue records:", plan_revenue.count())

            reconciliation.show(truncate=False)

            print("\nMETERGUARD GOLD PROCESSING COMPLETED")

        finally:
            self.spark.stop()


def main():
    processor = GoldDataProcessor()
    processor.run()


if __name__ == "__main__":
    main()
