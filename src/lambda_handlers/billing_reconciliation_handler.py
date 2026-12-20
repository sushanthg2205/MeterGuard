"""Local AWS Lambda-style handler for billing reconciliation."""

from src.common.logger import get_logger
from src.integrity.billing_reconciler import BillingReconciler


logger = get_logger(__name__)


def handle_billing_reconciliation(event, reconciler=None):
    """
    Reconcile generated invoices against warehouse billing records.

    Args:
        event: Dictionary containing billing_period.
        reconciler: Optional BillingReconciler instance for testing.

    Returns:
        Dictionary containing reconciliation status and report.
    """

    event = event or {}

    billing_period = event.get("billing_period")

    if not billing_period:
        return {
            "status": "FAILED",
            "message": "billing_period is required in the event."
        }

    try:
        logger.info(
            "Billing reconciliation handler started for %s",
            billing_period
        )

        billing_reconciler = reconciler or BillingReconciler()

        report = billing_reconciler.reconcile(billing_period)

        reconciliation_status = report[
            "reconciliation_status"
        ]

        if reconciliation_status == "PASS":
            status = "SUCCESS"
            message = "Billing reconciliation passed."
        else:
            status = "FAILED"
            message = "Billing reconciliation detected discrepancies."

        result = {
            "status": status,
            "message": message,
            "billing_period": billing_period,
            "reconciliation_status": reconciliation_status,
            "reconciliation_report": report
        }

        logger.info(
            "Billing reconciliation handler finished: status=%s",
            status
        )

        return result

    except Exception as exc:
        logger.exception(
            "Billing reconciliation handler failed"
        )

        return {
            "status": "FAILED",
            "billing_period": billing_period,
            "message": "Billing reconciliation execution failed.",
            "error": str(exc)
        }


def lambda_handler(event, context=None):
    """AWS Lambda-compatible local entry point."""

    return handle_billing_reconciliation(event)
