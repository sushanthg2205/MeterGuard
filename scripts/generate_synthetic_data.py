import sys
from pathlib import Path


def main():
    project_root = Path(__file__).resolve().parent.parent

    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from src.common.logger import get_logger
    from src.ingestion.data_generator import MeterGuardDataGenerator

    logger = get_logger("synthetic_data_generation")

    logger.info("Starting MeterGuard synthetic data generation")

    generator = MeterGuardDataGenerator(seed=42)

    manifest = generator.generate_all(
        customer_count=1000,
        plan_count=20,
        endpoint_count=50,
        event_count=100000,
        duplicate_count=1000,
        invalid_count=500,
    )

    print("\n" + "=" * 60)
    print("       METERGUARD SYNTHETIC DATA GENERATION")
    print("=" * 60)

    for name, value in manifest.items():
        print(f"{name:<35}: {value}")

    print("\nDATA GENERATION COMPLETED SUCCESSFULLY")

    logger.info("Synthetic data generation completed")


if __name__ == "__main__":
    main()
