
import json

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


class SilverDataProcessor:
    """Transform Bronze API usage events into clean Silver Parquet data."""

    EVENT_SCHEMA = StructType([
        StructField("event_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("plan_id", StringType(), True),
        StructField("endpoint_id", StringType(), True),
        StructField("api_name", StringType(), True),
        StructField("http_method", StringType(), True),
        StructField("event_timestamp", StringType(), True),
        StructField("http_status", IntegerType(), True),
        StructField("response_time_ms", LongType(), True),
        StructField("request_size_bytes", LongType(), True),
        StructField("response_size_bytes", LongType(), True),
        StructField("usage_units", LongType(), True),
        StructField("region", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("idempotency_key", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("source", StringType(), True),
    ])

    def __init__(self):
        self.project_root = Path(__file__).resolve().parents[2]
        self.bronze_file = (
            self.project_root / "data/bronze/usage_events.jsonl"
        )
        self.raw_path = self.project_root / "data/raw"
        self.silver_path = self.project_root / "data/silver/usage_events"
        self.quarantine_path = (
            self.project_root / "data/quarantine/silver_invalid_events"
        )
        self.audit_path = (
            self.project_root / "data/audit/silver_processing_report.json"
        )

        self.spark = (
            SparkSession.builder
            .appName("MeterGuard-Silver-Processing")
            .master("local[*]")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate()
        )

        self.spark.sparkContext.setLogLevel("WARN")

    def load_reference_ids(self, file_name, id_column):
        path = str(self.raw_path / file_name)

        reference_df = (
            self.spark.read
            .option("multiLine", "false")
            .json(path)
            .select(F.col(id_column))
            .dropDuplicates()
        )

        return reference_df

    def read_bronze(self):
        if not self.bronze_file.exists():
            raise FileNotFoundError(
                f"Bronze input not found: {self.bronze_file}"
            )

        return (
            self.spark.read
            .schema(self.EVENT_SCHEMA)
            .json(str(self.bronze_file))
        )

    def transform(self, bronze_df):
        timestamp_format = "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX"

        transformed = (
            bronze_df
            .withColumn(
                "event_timestamp",
                F.to_timestamp(
                    F.col("event_timestamp"),
                    timestamp_format,
                ),
            )
            .withColumn(
                "http_method",
                F.upper(F.trim(F.col("http_method"))),
            )
            .withColumn(
                "api_name",
                F.trim(F.col("api_name")),
            )
            .withColumn(
                "region",
                F.upper(F.trim(F.col("region"))),
            )
            .withColumn(
                "currency",
                F.upper(F.trim(F.col("currency"))),
            )
            .withColumn(
                "ingestion_date",
                F.to_date(F.col("event_timestamp")),
            )
            .withColumn(
                "processed_at",
                F.current_timestamp(),
            )
        )

        customers = self.load_reference_ids(
            "customers.jsonl",
            "customer_id",
        ).withColumnRenamed("customer_id", "ref_customer_id")

        plans = self.load_reference_ids(
            "subscription_plans.jsonl",
            "plan_id",
        ).withColumnRenamed("plan_id", "ref_plan_id")

        endpoints = self.load_reference_ids(
            "api_endpoints.jsonl",
            "endpoint_id",
        ).withColumnRenamed("endpoint_id", "ref_endpoint_id")

        checked = (
            transformed
            .join(
                F.broadcast(customers),
                transformed.customer_id == customers.ref_customer_id,
                "left",
            )
            .join(
                F.broadcast(plans),
                transformed.plan_id == plans.ref_plan_id,
                "left",
            )
            .join(
                F.broadcast(endpoints),
                transformed.endpoint_id == endpoints.ref_endpoint_id,
                "left",
            )
        )

        invalid_condition = (
            F.col("event_id").isNull()
            | (F.trim(F.col("event_id")) == "")
            | F.col("customer_id").isNull()
            | F.col("ref_customer_id").isNull()
            | F.col("ref_plan_id").isNull()
            | F.col("ref_endpoint_id").isNull()
            | F.col("api_name").isNull()
            | (F.col("api_name") == "")
            | F.col("http_method").isNull()
            | (~F.col("http_method").isin(
                "GET", "POST", "PUT", "PATCH", "DELETE"
            ))
            | F.col("event_timestamp").isNull()
            | F.col("http_status").isNull()
            | (~F.col("http_status").between(100, 599))
            | F.col("response_time_ms").isNull()
            | (F.col("response_time_ms") < 0)
            | F.col("request_size_bytes").isNull()
            | (F.col("request_size_bytes") < 0)
            | F.col("response_size_bytes").isNull()
            | (F.col("response_size_bytes") < 0)
            | F.col("usage_units").isNull()
            | (F.col("usage_units") <= 0)
            | F.col("region").isNull()
            | (F.col("region") == "")
            | F.col("currency").isNull()
            | (F.col("currency") == "")
            | F.col("idempotency_key").isNull()
            | (F.col("idempotency_key") == "")
        )

        invalid_df = (
            checked
            .filter(invalid_condition)
            .withColumn(
                "quarantine_reason",
                F.concat_ws(
                    "; ",
                    F.when(
                        F.col("event_id").isNull()
                        | (F.trim(F.col("event_id")) == ""),
                        F.lit("Missing event_id"),
                    ),
                    F.when(
                        F.col("ref_customer_id").isNull(),
                        F.lit("Unknown customer_id"),
                    ),
                    F.when(
                        F.col("ref_plan_id").isNull(),
                        F.lit("Unknown plan_id"),
                    ),
                    F.when(
                        F.col("ref_endpoint_id").isNull(),
                        F.lit("Unknown endpoint_id"),
                    ),
                    F.when(
                        F.col("event_timestamp").isNull(),
                        F.lit("Invalid event_timestamp"),
                    ),
                    F.when(
                        F.col("http_status").isNull()
                        | (~F.col("http_status").between(100, 599)),
                        F.lit("Invalid http_status"),
                    ),
                    F.when(
                        F.col("usage_units").isNull()
                        | (F.col("usage_units") <= 0),
                        F.lit("Invalid usage_units"),
                    ),
                    F.when(
                        F.col("response_time_ms").isNull()
                        | (F.col("response_time_ms") < 0),
                        F.lit("Invalid response_time_ms"),
                    ),
                ),
            )
        )

        clean_df = (
            checked
            .filter(~invalid_condition)
            .drop(
                "ref_customer_id",
                "ref_plan_id",
                "ref_endpoint_id",
            )
            .dropDuplicates(["event_id"])
        )

        return clean_df, invalid_df

    def run(self):
        print("\nStarting PySpark Silver processing...")

        bronze_df = self.read_bronze()
        bronze_count = bronze_df.count()

        print(f"Bronze input records: {bronze_count:,}")

        clean_df, invalid_df = self.transform(bronze_df)

        clean_count = clean_df.count()
        invalid_count = invalid_df.count()

        self.silver_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )
        self.quarantine_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )
        self.audit_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        (
            clean_df.write
            .mode("overwrite")
            .partitionBy("ingestion_date")
            .parquet(str(self.silver_path))
        )

        (
            invalid_df.write
            .mode("overwrite")
            .parquet(str(self.quarantine_path))
        )

        report = {
            "processing_layer": "SILVER",
            "engine": "PySpark",
            "bronze_input_records": bronze_count,
            "silver_clean_records": clean_count,
            "silver_invalid_records": invalid_count,
            "processing_completed_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "silver_output": str(self.silver_path),
            "quarantine_output": str(self.quarantine_path),
        }

        with self.audit_path.open(
            "w",
            encoding="utf-8",
        ) as file:
            json.dump(report, file, indent=4)

        print("\nSILVER PROCESSING SUMMARY")
        for key, value in report.items():
            print(f"{key:<30}: {value}")

        self.spark.stop()

        return report


def main():
    processor = SilverDataProcessor()
    processor.run()


if __name__ == "__main__":
    main()
