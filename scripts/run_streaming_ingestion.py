
import sys
from pathlib import Path


def main():
    project_root = Path(__file__).resolve().parent.parent

    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from src.streaming.stream_processor import (
        LocalStreamingIngestion,
    )

    print("=" * 65)
    print("       METERGUARD STREAMING INGESTION")
    print("=" * 65)

    pipeline = LocalStreamingIngestion(batch_size=1000)
    metrics = pipeline.run()

    print("\n" + "=" * 65)
    print("       STREAMING INGESTION SUMMARY")
    print("=" * 65)

    for name, value in metrics.items():
        print(f"{name:<25}: {value}")

    print("\nSTREAMING INGESTION COMPLETED")


if __name__ == "__main__":
    main()
