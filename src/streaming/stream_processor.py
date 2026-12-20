
import json
from datetime import datetime, timezone
from itertools import islice

from config.settings import settings
from src.streaming.event_validator import UsageEventValidator


class LocalStreamingIngestion:
    """Simulate streaming ingestion and local Firehose file delivery."""

    def __init__(self, batch_size=1000):
        self.batch_size = batch_size

        self.raw_path = settings.RAW_DATA_PATH
        self.bronze_path = settings.BRONZE_DATA_PATH
        self.quarantine_path = settings.QUARANTINE_DATA_PATH
        self.audit_path = settings.AUDIT_PATH

        self.metrics = {
            "total_received": 0,
            "valid_events": 0,
            "invalid_events": 0,
            "duplicate_events": 0,
            "batches_processed": 0,
        }

        self.seen_event_ids = set()

    @staticmethod
    def read_reference_data(file_path):
        records = []

        with file_path.open(encoding="utf-8") as file:
            for line in file:
                if line.strip():
                    records.append(json.loads(line))

        return records

    @staticmethod
    def append_jsonl(file_path, records):
        if not records:
            return

        with file_path.open("a", encoding="utf-8") as file:
            for record in records:
                file.write(
                    json.dumps(record, ensure_ascii=False) + "\n"
                )

    def read_batches(self, file_path):
        """Read the source JSONL file in bounded-size batches."""
        with file_path.open(encoding="utf-8") as file:
            line_number = 0

            while True:
                batch = []

                for line in islice(file, self.batch_size):
                    line_number += 1

                    if not line.strip():
                        continue

                    try:
                        event = json.loads(line)
                        batch.append((line_number, event, None))
                    except json.JSONDecodeError as exc:
                        batch.append(
                            (line_number, None, str(exc))
                        )

                if not batch:
                    break

                yield batch

    def prepare_output(self):
        self.bronze_path.mkdir(parents=True, exist_ok=True)
        self.quarantine_path.mkdir(parents=True, exist_ok=True)
        self.audit_path.mkdir(parents=True, exist_ok=True)

        output_files = [
            self.bronze_path / "usage_events.jsonl",
            self.quarantine_path / "invalid_events.jsonl",
            self.quarantine_path / "duplicate_events.jsonl",
        ]

        # Start a clean ingestion run.
        for file_path in output_files:
            file_path.write_text("", encoding="utf-8")

    def process_batch(self, batch, validator):
        bronze_records = []
        invalid_records = []
        duplicate_records = []

        for line_number, event, parse_error in batch:
            self.metrics["total_received"] += 1

            if parse_error:
                invalid_records.append({
                    "source_line_number": line_number,
                    "raw_event": None,
                    "errors": [f"Invalid JSON: {parse_error}"],
                })
                self.metrics["invalid_events"] += 1
                continue

            is_valid, errors = validator.validate(event)

            if not is_valid:
                invalid_records.append({
                    "source_line_number": line_number,
                    "raw_event": event,
                    "errors": errors,
                })
                self.metrics["invalid_events"] += 1
                continue

            event_id = event["event_id"]

            if event_id in self.seen_event_ids:
                duplicate_records.append({
                    "source_line_number": line_number,
                    "event_id": event_id,
                    "event": event,
                    "reason": "Duplicate event_id",
                })
                self.metrics["duplicate_events"] += 1
                continue

            self.seen_event_ids.add(event_id)
            bronze_records.append(event)
            self.metrics["valid_events"] += 1

        self.append_jsonl(
            self.bronze_path / "usage_events.jsonl",
            bronze_records,
        )
        self.append_jsonl(
            self.quarantine_path / "invalid_events.jsonl",
            invalid_records,
        )
        self.append_jsonl(
            self.quarantine_path / "duplicate_events.jsonl",
            duplicate_records,
        )

        self.metrics["batches_processed"] += 1

    def run(self):
        print("\nLoading reference data...")

        customers = self.read_reference_data(
            self.raw_path / "customers.jsonl"
        )
        plans = self.read_reference_data(
            self.raw_path / "subscription_plans.jsonl"
        )
        endpoints = self.read_reference_data(
            self.raw_path / "api_endpoints.jsonl"
        )

        validator = UsageEventValidator(
            customers=customers,
            plans=plans,
            endpoints=endpoints,
        )

        self.prepare_output()

        source_file = self.raw_path / "usage_events.jsonl"

        print("Starting local streaming ingestion...")
        print(f"Batch size: {self.batch_size:,}")

        for batch in self.read_batches(source_file):
            self.process_batch(batch, validator)

            print(
                f"Batch {self.metrics['batches_processed']:>3}: "
                f"{self.metrics['total_received']:,} events received"
            )

        self.metrics["completed_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        report_path = self.audit_path / "stream_ingestion_report.json"

        with report_path.open("w", encoding="utf-8") as file:
            json.dump(self.metrics, file, indent=4)

        return self.metrics
