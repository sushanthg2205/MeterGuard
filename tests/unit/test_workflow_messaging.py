"""Tests for billing workflow queue and notification integration."""

from src.messaging.queue_manager import (
    SUCCESS_QUEUE,
    ERROR_QUEUE,
)
from src.orchestration.billing_workflow import BillingWorkflow


class FakeMessageQueue:
    """Capture messages sent by the workflow."""

    def __init__(self, should_fail=False):
        self.messages = []
        self.should_fail = should_fail

    def send_message(self, queue_name, message_body):
        if self.should_fail:
            raise RuntimeError("Queue unavailable")

        message = {
            "queue_name": queue_name,
            "message_body": message_body,
        }
        self.messages.append(message)

        return {
            "message_id": "test-message-id",
            "queue_name": queue_name,
            "message_status": "AVAILABLE",
        }


class FakeNotificationService:
    """Capture notifications published by the workflow."""

    def __init__(self):
        self.notifications = []

    def publish(self, topic_name, subject, message):
        notification = {
            "topic_name": topic_name,
            "subject": subject,
            "message": message,
        }
        self.notifications.append(notification)

        return {
            "notification_id": "test-notification-id",
            "topic_name": topic_name,
            "notification_status": "PUBLISHED",
        }


def successful_invoice_handler(event):
    return {
        "status": "SUCCESS",
        "created": 10,
        "skipped": 0,
        "errors": 0,
    }


def successful_reconciliation_handler(event):
    return {
        "status": "SUCCESS",
        "reconciliation_status": "PASS",
    }


def failed_invoice_handler(event):
    return {
        "status": "FAILED",
        "error": "Invoice generation failed.",
    }


def test_successful_workflow_routes_success_message():
    queue = FakeMessageQueue()
    notifications = FakeNotificationService()

    workflow = BillingWorkflow(
        invoice_handler=successful_invoice_handler,
        reconciliation_handler=successful_reconciliation_handler,
        message_queue=queue,
        notification_service=notifications,
    )

    result = workflow.run("2026-12")

    assert result["workflow_status"] == "SUCCEEDED"

    assert len(queue.messages) == 1
    assert queue.messages[0]["queue_name"] == SUCCESS_QUEUE
    assert (
        queue.messages[0]["message_body"]["workflow_status"]
        == "SUCCEEDED"
    )

    assert len(notifications.notifications) == 1
    assert (
        notifications.notifications[0]["topic_name"]
        == "billing_success"
    )

    assert result["messaging"]["queue"]["status"] == "SENT"
    assert (
        result["messaging"]["notification"]["status"]
        == "PUBLISHED"
    )


def test_failed_workflow_routes_error_message():
    queue = FakeMessageQueue()
    notifications = FakeNotificationService()

    workflow = BillingWorkflow(
        invoice_handler=failed_invoice_handler,
        message_queue=queue,
        notification_service=notifications,
    )

    result = workflow.run("2026-12")

    assert result["workflow_status"] == "FAILED"

    assert len(queue.messages) == 1
    assert queue.messages[0]["queue_name"] == ERROR_QUEUE

    assert len(notifications.notifications) == 1
    assert (
        notifications.notifications[0]["topic_name"]
        == "billing_alerts"
    )

    assert result["messaging"]["queue"]["status"] == "SENT"
    assert (
        result["messaging"]["notification"]["status"]
        == "PUBLISHED"
    )


def test_queue_failure_does_not_change_workflow_status():
    queue = FakeMessageQueue(should_fail=True)
    notifications = FakeNotificationService()

    workflow = BillingWorkflow(
        invoice_handler=successful_invoice_handler,
        reconciliation_handler=successful_reconciliation_handler,
        message_queue=queue,
        notification_service=notifications,
    )

    result = workflow.run("2026-12")

    assert result["workflow_status"] == "SUCCEEDED"
    assert result["messaging"]["queue"]["status"] == "FAILED"

    # Notification publishing should still be attempted.
    assert len(notifications.notifications) == 1
    assert (
        result["messaging"]["notification"]["status"]
        == "PUBLISHED"
    )
