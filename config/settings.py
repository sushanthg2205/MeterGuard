from pathlib import Path
from dotenv import load_dotenv
import os

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")
load_dotenv(PROJECT_ROOT / ".env.example")


class Settings:
    APP_NAME = os.getenv("APP_NAME", "MeterGuard")
    APP_ENV = os.getenv("APP_ENV", "development")
    APP_HOST = os.getenv("APP_HOST", "127.0.0.1")
    APP_PORT = int(os.getenv("APP_PORT", "8000"))

    DATA_ROOT = PROJECT_ROOT / os.getenv("DATA_ROOT", "data")
    RAW_DATA_PATH = PROJECT_ROOT / os.getenv("RAW_DATA_PATH", "data/raw")
    BRONZE_DATA_PATH = PROJECT_ROOT / os.getenv("BRONZE_DATA_PATH", "data/bronze")
    SILVER_DATA_PATH = PROJECT_ROOT / os.getenv("SILVER_DATA_PATH", "data/silver")
    GOLD_DATA_PATH = PROJECT_ROOT / os.getenv("GOLD_DATA_PATH", "data/gold")
    QUARANTINE_DATA_PATH = PROJECT_ROOT / os.getenv(
        "QUARANTINE_DATA_PATH", "data/quarantine"
    )

    CHECKPOINT_PATH = PROJECT_ROOT / "data/checkpoints"
    AUDIT_PATH = PROJECT_ROOT / "data/audit"
    WAREHOUSE_PATH = PROJECT_ROOT / os.getenv(
        "WAREHOUSE_PATH", "data/warehouse/meterguard.duckdb"
    )

    LOG_PATH = PROJECT_ROOT / "logs"

    STREAM_BATCH_SIZE = int(os.getenv("STREAM_BATCH_SIZE", "1000"))
    STREAM_INTERVAL_SECONDS = int(
        os.getenv("STREAM_INTERVAL_SECONDS", "2")
    )

    BILLING_CURRENCY = os.getenv("BILLING_CURRENCY", "INR")
    DEFAULT_PRICE_PER_CALL = float(
        os.getenv("DEFAULT_PRICE_PER_CALL", "0.05")
    )

    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")


settings = Settings()
