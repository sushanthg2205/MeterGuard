"""Local AWS Lambda-style handler for invoice generation."""

from src.billing.billing_engine import BillingEngine
from src.common.logger import get_logger


logger = get_logger(__name__)


def handle_invoice_generation(event, engine=None):
    """
    Generate invoices for the requested billing period.

    Args:
        event: Dictionary containing billing_period.
        engine: Optional BillingEngine instance for testing.

    Returns:
        Dictionary containing execution status and billing results.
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
            "Invoice generation handler started for %s",
            billing_period
        )

        billing_engine = engine or BillingEngine()

        billing_report = billing_engine.generate_invoices(
            billing_period
        )

        invoice_summary = billing_engine.get_invoice_summary(
            billing_period
        )

        if billing_report["invoice_errors"] > 0:
            status = "FAILED"
            message = "Invoice generation completed with errors."
        else:
            status = "SUCCESS"
            message = "Invoice generation completed successfully."

        result = {
            "status": status,
            "message": message,
            "billing_period": billing_period,
            "billing_report": billing_report,
            "invoice_summary": invoice_summary
        }

        logger.info(
            "Invoice generation handler finished: status=%s",
            status
        )

        return result

    except Exception as exc:
        logger.exception("Invoice generation handler failed")

        return {
            "status": "FAILED",
            "billing_period": billing_period,
            "message": "Invoice generation failed.",
            "error": str(exc)
        }


def lambda_handler(event, context=None):
    """
    AWS Lambda-compatible entry point.

    The context argument is included for compatibility.
    It is not used in this local implementation.
    """

    return handle_invoice_generation(event)
