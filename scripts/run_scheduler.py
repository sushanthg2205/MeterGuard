
import argparse
import json
import logging
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def main():
    from src.scheduling.local_scheduler import LocalBillingScheduler

    parser = argparse.ArgumentParser(
        description="MeterGuard local billing scheduler"
    )
    parser.add_argument(
        "--billing-period",
        default="2026-12",
        help="Billing period in YYYY-MM format",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Run the scheduler repeatedly",
    )
    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=3600,
        help="Interval between executions when loop mode is enabled",
    )
    parser.add_argument(
        "--max-runs",
        type=int,
        default=None,
        help="Maximum executions in loop mode",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    scheduler = LocalBillingScheduler()

    if args.loop:
        scheduler.run_forever(
            billing_period=args.billing_period,
            interval_seconds=args.interval_seconds,
            max_runs=args.max_runs,
        )
        return

    result = scheduler.run_once(args.billing_period)

    print("\n" + "=" * 60)
    print("       METERGUARD SCHEDULED BILLING EXECUTION")
    print("=" * 60)
    print(json.dumps(result, indent=4, default=str))

    print("\nEXECUTION HISTORY")
    print(json.dumps(scheduler.get_execution_history(limit=5), indent=4))


if __name__ == "__main__":
    main()
