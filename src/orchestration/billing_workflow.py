"""MeterGuard local Step Functions-style billing workflow."""

import json
from datetime import datetime, timezone

from src.common.logger import get_logger
from src.lambda_handlers.invoice_generation_handler import (
    handle_invoice_generation,
)
from src.lambda_handlers.billing_reconciliation_handler import (
    handle_billing_reconciliation,
)
from src.messaging.queue_manager import (
    LocalMessageQueue,
    SUCCESS_QUEUE,
    ERROR_QUEUE,
)
from src.messaging.notification_service import (
    LocalNotificationService,
)


logger = get_logger(__name__)


class BillingWorkflow:
    """Coordinate billing, reconciliation, queueing, and notifications."""

    def __init__(
        self,
        invoice_handler=None,
        reconciliation_handler=None,
        message_queue=None,
        notification_service=None,
    ):
        self.invoice_handler = (
            invoice_handler or handle_invoice_generation
        )
        self.reconciliation_handler = (
            reconciliation_handler or handle_billing_reconciliation
        )
        self.message_queue = message_queue
        self.notification_service = notification_service

    def run(self, billing_period):
        """Execute invoice generation and billing reconciliation."""

        execution_started_at = datetime.now(
            timezone.utc
        ).isoformat()

        result = {
            "workflow_name": "MeterGuardBillingWorkflow",
            "billing_period": billing_period,
            "workflow_status": "RUNNING",
            "started_at": execution_started_at,
            "completed_at": None,
            "steps": [],
        }

        if not billing_period:
            result["workflow_status"] = "FAILED"
            result["error"] = "billing_period is required."
            return self._complete(result)

        logger.info(
            "Billing workflow started for %s",
            billing_period,
        )

        event = {"billing_period": billing_period}

        # Step 1: Generate invoices.
        logger.info("Workflow step 1: Invoice generation")

        try:
            invoice_result = self.invoice_handler(event)
        except Exception as exc:
            logger.exception("Invoice generation raised an exception")
            invoice_result = {
                "status": "FAILED",
                "error": str(exc),
            }

        result["steps"].append({
            "step_name": "INVOICE_GENERATION",
            "status": invoice_result.get("status", "FAILED"),
            "result": invoice_result,
        })

        if invoice_result.get("status") != "SUCCESS":
            result["workflow_status"] = "FAILED"
            result["error"] = (
                "Workflow stopped because invoice generation failed."
            )
            return self._complete(result)

        # Step 2: Reconcile generated invoices.
        logger.info("Workflow step 2: Billing reconciliation")

        try:
            reconciliation_result = self.reconciliation_handler(event)
        except Exception as exc:
            logger.exception("Billing reconciliation raised an exception")
            reconciliation_result = {
                "status": "FAILED",
                "error": str(exc),
            }

        result["steps"].append({
            "step_name": "BILLING_RECONCILIATION",
            "status": reconciliation_result.get(
                "status", "FAILED"
            ),
            "result": reconciliation_result,
        })

        if reconciliation_result.get("status") != "SUCCESS":
            result["workflow_status"] = "FAILED"
            result["error"] = (
                "Workflow stopped because billing reconciliation failed."
            )
            return self._complete(result)

        result["workflow_status"] = "SUCCEEDED"

        logger.info(
            "Billing workflow completed successfully for %s",
            billing_period,
        )

        return self._complete(result)

    def _complete(self, result):
        """Finalize the workflow and route its outcome."""

        result["completed_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        logger.info(
            "Workflow execution status: %s",
            result["workflow_status"],
        )

        self._route_outcome(result)

        return result

    def _route_outcome(self, result):
        """Send the workflow outcome to the queue and notification service."""

        if (
            self.message_queue is None
            and self.notification_service is None
        ):
            return

        succeeded = result["workflow_status"] == "SUCCEEDED"

        queue_name = SUCCESS_QUEUE if succeeded else ERROR_QUEUE
        topic_name = "billing_success" if succeeded else "billing_alerts"

        subject = (
            "MeterGuard Billing Completed"
            if succeeded
            else "MeterGuard Billing Alert"
        )

        payload = {
            key: value
            for key, value in result.items()
            if key != "messaging"
        }

        messaging_result = {}

        if self.message_queue is not None:
            try:
                queue_result = self.message_queue.send_message(
                    queue_name=queue_name,
                    message_body=payload,
                )
                messaging_result["queue"] = {
                    "status": "SENT",
                    "result": queue_result,
                }
                logger.info(
                    "Workflow outcome sent to queue: %s",
                    queue_name,
                )
            except Exception as exc:
                logger.exception("Failed to send workflow outcome to queue")
                messaging_result["queue"] = {
                    "status": "FAILED",
                    "error": str(exc),
                }

        if self.notification_service is not None:
            try:
                notification_result = self.notification_service.publish(
                    topic_name=topic_name,
                    subject=subject,
                    message=payload,
                )
                messaging_result["notification"] = {
                    "status": "PUBLISHED",
                    "result": notification_result,
                }
                logger.info(
                    "Workflow notification published: %s",
                    topic_name,
                )
            except Exception as exc:
                logger.exception("Failed to publish workflow notification")
                messaging_result["notification"] = {
                    "status": "FAILED",
                    "error": str(exc),
                }

        result["messaging"] = messaging_result


def main():
    """Run the local billing workflow with queue and notifications."""

    workflow = BillingWorkflow(
        message_queue=LocalMessageQueue(),
        notification_service=LocalNotificationService(),
    )

    result = workflow.run("2026-12")

    print("\n" + "=" * 60)
    print("       METERGUARD BILLING WORKFLOW")
    print("=" * 60)

    print(json.dumps(result, indent=4))

    print("\nFINAL WORKFLOW STATUS:")
    print(result["workflow_status"])

    print("\nMESSAGING STATUS:")
    print(json.dumps(result.get("messaging", {}), indent=4))


if __name__ == "__main__":
    main()
