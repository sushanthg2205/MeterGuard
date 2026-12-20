import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from config.settings import settings
from src.common.constants import DEFAULT_CURRENCY
from src.common.utils import write_jsonl


class MeterGuardDataGenerator:
    """Generate deterministic synthetic SaaS API metering data."""

    def __init__(self, seed: int = 42):
        self.random = random.Random(seed)
        self.seed = seed

        self.customers = []
        self.plans = []
        self.endpoints = []
        self.usage_events = []

        self.generated_at = datetime.now(timezone.utc)
        self.start_time = self.generated_at - timedelta(days=30)

    def _timestamp(self, start=None, end=None):
        start = start or self.start_time
        end = end or self.generated_at

        seconds = int((end - start).total_seconds())
        offset = self.random.randint(0, max(seconds, 0))

        return (start + timedelta(seconds=offset)).isoformat()

    def generate_plans(self, count: int = 20):
        """Generate subscription plans with pricing in paise."""

        tiers = ["STARTER", "GROWTH", "BUSINESS", "ENTERPRISE"]

        for index in range(count):
            tier = tiers[index % len(tiers)]
            multiplier = index // len(tiers) + 1

            plan = {
                "plan_id": f"PLAN{index + 1:03d}",
                "plan_name": f"{tier}_{multiplier}",
                "tier": tier,
                "monthly_fee_paise": (
                    0 if tier == "STARTER"
                    else 49900 * multiplier
                ),
                "included_calls": 10000 * multiplier,
                "overage_price_per_1000_calls_paise": (
                    5000 if tier == "STARTER"
                    else 4000 if tier == "GROWTH"
                    else 3000 if tier == "BUSINESS"
                    else 2000
                ),
                "currency": DEFAULT_CURRENCY,
                "billing_cycle": "MONTHLY",
                "is_active": True,
            }

            self.plans.append(plan)

        return self.plans

    def generate_endpoints(self, count: int = 50):
        """Generate API endpoints and their usage weights."""

        categories = [
            "AUTHENTICATION",
            "PAYMENTS",
            "CUSTOMER_DATA",
            "ANALYTICS",
            "NOTIFICATIONS",
            "SEARCH",
            "DOCUMENTS",
            "REPORTING",
            "INVENTORY",
            "GENERAL",
        ]

        for index in range(count):
            category = categories[index % len(categories)]

            endpoint = {
                "endpoint_id": f"API{index + 1:03d}",
                "api_name": f"{category.lower()}_api",
                "endpoint_path": f"/api/v1/{category.lower()}/{index + 1}",
                "http_method": self.random.choice(
                    ["GET", "POST", "PUT", "DELETE"]
                ),
                "category": category,
                "usage_units": self.random.choice([1, 1, 1, 2, 3, 5]),
                "is_active": True,
            }

            self.endpoints.append(endpoint)

        return self.endpoints

    def generate_customers(self, count: int = 1000):
        """Generate customer subscription information."""

        company_types = [
            "TECH",
            "FINANCE",
            "HEALTHCARE",
            "RETAIL",
            "EDUCATION",
            "LOGISTICS",
            "MEDIA",
            "SAAS",
        ]

        regions = [
            "ap-south-1",
            "ap-southeast-1",
            "us-east-1",
            "us-west-2",
            "eu-west-1",
        ]

        for index in range(count):
            company_type = self.random.choice(company_types)
            plan = self.random.choice(self.plans)

            customer = {
                "customer_id": f"CUST{index + 1:05d}",
                "customer_name": (
                    f"{company_type.title()} Company {index + 1:05d}"
                ),
                "email": f"customer{index + 1:05d}@example.com",
                "company_type": company_type,
                "plan_id": plan["plan_id"],
                "region": self.random.choice(regions),
                "account_status": self.random.choices(
                    ["ACTIVE", "SUSPENDED", "INACTIVE"],
                    weights=[90, 5, 5],
                    k=1,
                )[0],
                "created_at": self._timestamp(),
                "currency": DEFAULT_CURRENCY,
            }

            self.customers.append(customer)

        return self.customers

    def generate_usage_events(self, count: int = 100000):
        """Generate valid API usage events."""

        active_customers = [
            customer
            for customer in self.customers
            if customer["account_status"] == "ACTIVE"
        ]

        for _ in range(count):
            customer = self.random.choice(active_customers)
            endpoint = self.random.choice(self.endpoints)

            status = self.random.choices(
                [200, 201, 204, 400, 401, 403, 404, 429, 500, 503],
                weights=[55, 10, 5, 7, 3, 2, 5, 4, 6, 3],
                k=1,
            )[0]

            event = {
                "event_id": f"EVT{len(self.usage_events) + 1:012d}",
                "customer_id": customer["customer_id"],
                "plan_id": customer["plan_id"],
                "endpoint_id": endpoint["endpoint_id"],
                "api_name": endpoint["api_name"],
                "http_method": endpoint["http_method"],
                "event_timestamp": self._timestamp(),
                "http_status": status,
                "response_time_ms": self.random.randint(10, 5000),
                "request_size_bytes": self.random.randint(100, 50000),
                "response_size_bytes": self.random.randint(100, 500000),
                "usage_units": endpoint["usage_units"],
                "region": customer["region"],
                "currency": DEFAULT_CURRENCY,
                "idempotency_key": f"IDEM{len(self.usage_events) + 1:012d}",
                "event_type": "API_CALL",
                "source": "SYNTHETIC",
            }

            self.usage_events.append(event)

        return self.usage_events

    def inject_anomalies(self, duplicate_count: int = 1000,
                         invalid_count: int = 500):
        """Inject controlled duplicate and invalid usage records."""

        if duplicate_count > len(self.usage_events):
            raise ValueError("Duplicate count exceeds valid event count.")

        if invalid_count < 0 or duplicate_count < 0:
            raise ValueError("Anomaly counts cannot be negative.")

        duplicates = self.random.sample(
            self.usage_events,
            duplicate_count,
        )

        duplicate_records = [
            dict(event) for event in duplicates
        ]

        invalid_records = []

        for index in range(invalid_count):
            event = dict(
                self.random.choice(self.usage_events)
            )

            event["event_id"] = f"INVALID{index + 1:05d}"

            anomaly_type = index % 4

            if anomaly_type == 0:
                event["customer_id"] = "UNKNOWN_CUSTOMER"

            elif anomaly_type == 1:
                event["http_status"] = 999

            elif anomaly_type == 2:
                event["response_time_ms"] = -100

            else:
                event.pop("event_timestamp", None)

            invalid_records.append(event)

        self.usage_events.extend(duplicate_records)
        self.usage_events.extend(invalid_records)

        self.random.shuffle(self.usage_events)

        return {
            "duplicate_records": duplicate_count,
            "invalid_records": invalid_count,
        }

    def save_datasets(self):
        """Save generated datasets as JSONL files."""

        raw_path = Path(settings.RAW_DATA_PATH)
        raw_path.mkdir(parents=True, exist_ok=True)

        write_jsonl(
            self.customers,
            raw_path / "customers.jsonl",
        )

        write_jsonl(
            self.plans,
            raw_path / "subscription_plans.jsonl",
        )

        write_jsonl(
            self.endpoints,
            raw_path / "api_endpoints.jsonl",
        )

        write_jsonl(
            self.usage_events,
            raw_path / "usage_events.jsonl",
        )

        return raw_path

    def generate_all(
        self,
        customer_count: int = 1000,
        plan_count: int = 20,
        endpoint_count: int = 50,
        event_count: int = 100000,
        duplicate_count: int = 1000,
        invalid_count: int = 500,
    ):
        """Generate and save all MeterGuard synthetic datasets."""

        self.generate_plans(plan_count)
        self.generate_endpoints(endpoint_count)
        self.generate_customers(customer_count)
        self.generate_usage_events(event_count)

        anomalies = self.inject_anomalies(
            duplicate_count,
            invalid_count,
        )

        output_path = self.save_datasets()

        manifest = {
            "project": "MeterGuard",
            "seed": self.seed,
            "generated_at": self.generated_at.isoformat(),
            "customers": len(self.customers),
            "subscription_plans": len(self.plans),
            "api_endpoints": len(self.endpoints),
            "valid_unique_usage_events": event_count,
            "duplicate_records": anomalies["duplicate_records"],
            "invalid_records": anomalies["invalid_records"],
            "total_usage_event_records": len(self.usage_events),
            "expected_unique_valid_events": event_count,
            "currency": DEFAULT_CURRENCY,
            "output_directory": str(output_path),
        }

        write_jsonl(
            [manifest],
            output_path / "generation_manifest.jsonl",
        )

        return manifest

