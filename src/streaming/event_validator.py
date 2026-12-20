
from datetime import datetime


class UsageEventValidator:
    REQUIRED_FIELDS = [
        "event_id",
        "customer_id",
        "plan_id",
        "endpoint_id",
        "api_name",
        "http_method",
        "event_timestamp",
        "http_status",
        "response_time_ms",
        "request_size_bytes",
        "response_size_bytes",
        "usage_units",
        "region",
        "currency",
        "idempotency_key",
        "event_type",
        "source",
    ]

    def __init__(self, customers, plans, endpoints):
        self.customer_ids = {
            customer["customer_id"] for customer in customers
        }
        self.plan_ids = {
            plan["plan_id"] for plan in plans
        }
        self.endpoints = {
            endpoint["endpoint_id"]: endpoint
            for endpoint in endpoints
        }

    def validate(self, event):
        errors = []

        if not isinstance(event, dict):
            return False, ["Event must be a JSON object"]

        for field in self.REQUIRED_FIELDS:
            if field not in event or event[field] is None:
                errors.append(f"Missing required field: {field}")

        if errors:
            return False, errors

        if event["customer_id"] not in self.customer_ids:
            errors.append("Unknown customer_id")

        if event["plan_id"] not in self.plan_ids:
            errors.append("Unknown plan_id")

        endpoint = self.endpoints.get(event["endpoint_id"])

        if endpoint is None:
            errors.append("Unknown endpoint_id")
        elif event["api_name"] != endpoint["api_name"]:
            errors.append("api_name does not match endpoint_id")

        status = event["http_status"]

        if (
            not isinstance(status, int)
            or isinstance(status, bool)
            or not 100 <= status <= 599
        ):
            errors.append(
                "http_status must be an integer between 100 and 599"
            )

        for field in [
            "response_time_ms",
            "request_size_bytes",
            "response_size_bytes",
        ]:
            value = event[field]

            if (
                not isinstance(value, int)
                or isinstance(value, bool)
                or value < 0
            ):
                errors.append(
                    f"{field} must be a non-negative integer"
                )

        usage_units = event["usage_units"]

        if (
            not isinstance(usage_units, int)
            or isinstance(usage_units, bool)
            or usage_units <= 0
        ):
            errors.append("usage_units must be a positive integer")

        timestamp = event["event_timestamp"]

        try:
            if not isinstance(timestamp, str):
                raise ValueError("Timestamp must be a string")

            datetime.fromisoformat(
                timestamp.replace("Z", "+00:00")
            )
        except (ValueError, TypeError):
            errors.append(
                "event_timestamp must be a valid ISO timestamp"
            )

        if (
            not isinstance(event["currency"], str)
            or not event["currency"].strip()
        ):
            errors.append("currency must be a non-empty string")

        return len(errors) == 0, errors
