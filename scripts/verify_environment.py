import sys
from pathlib import Path

import boto3
import duckdb
import fastapi
import numpy
import pandas
import pyarrow
import pyspark
import pytest
import streamlit


def main():
    project_root = Path(__file__).resolve().parent.parent

    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from config.settings import settings
    from src.common.logger import get_logger

    logger = get_logger("environment_verification")
    logger.info("Starting MeterGuard environment verification")

    packages = {
        "Python": sys.version.split()[0],
        "PySpark": pyspark.__version__,
        "DuckDB": duckdb.__version__,
        "FastAPI": fastapi.__version__,
        "Pandas": pandas.__version__,
        "NumPy": numpy.__version__,
        "PyArrow": pyarrow.__version__,
        "Boto3": boto3.__version__,
        "Pytest": pytest.__version__,
        "Streamlit": streamlit.__version__,
    }

    print("\n" + "=" * 55)
    print("       METERGUARD ENVIRONMENT VERIFICATION")
    print("=" * 55)

    for name, version in packages.items():
        print(f"{name:<20}: {version}")

    directories = [
        settings.RAW_DATA_PATH,
        settings.BRONZE_DATA_PATH,
        settings.SILVER_DATA_PATH,
        settings.GOLD_DATA_PATH,
        settings.QUARANTINE_DATA_PATH,
        settings.CHECKPOINT_PATH,
        settings.AUDIT_PATH,
        settings.LOG_PATH,
        settings.WAREHOUSE_PATH.parent,
    ]

    print("\nDIRECTORY VERIFICATION")

    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)
        print(f"[PASS] {directory.relative_to(project_root)}")

    print("\n" + "=" * 55)
    print("METERGUARD ENVIRONMENT VERIFICATION PASSED")
    print("=" * 55)

    logger.info("Environment verification completed successfully")


if __name__ == "__main__":
    main()
