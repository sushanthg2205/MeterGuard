
"""Unit tests for the MeterGuard billing workflow."""

from src.orchestration.billing_workflow import BillingWorkflow


def test_successful_billing_workflow():
    """Both workflow steps should succeed."""

    def invoice_handler(event):
        return {
            "status": "SUCCESS",
            "billing_period": event["billing_period"],
        }

    def reconciliation_handler(event):
        return {
            "status": "SUCCESS",
            "reconciliation_status": "PASS",
        }

    workflow = BillingWorkflow(
        invoice_handler=invoice_handler,
        reconciliation_handler=reconciliation_handler,
    )

    result = workflow.run("2026-12")

    assert result["workflow_status"] == "SUCCEEDED"
    assert result["billing_period"] == "2026-12"
    assert len(result["steps"]) == 2
    assert result["steps"][0]["status"] == "SUCCESS"
    assert result["steps"][1]["status"] == "SUCCESS"
    assert result["started_at"] is not None
    assert result["completed_at"] is not None


def test_invoice_generation_failure_stops_workflow():
    """Reconciliation must not run if invoice generation fails."""

    reconciliation_called = False

    def invoice_handler(event):
        return {
            "status": "FAILED",
            "message": "Invoice generation failed.",
        }

    def reconciliation_handler(event):
        nonlocal reconciliation_called
        reconciliation_called = True
        return {"status": "SUCCESS"}

    workflow = BillingWorkflow(
        invoice_handler=invoice_handler,
        reconciliation_handler=reconciliation_handler,
    )

    result = workflow.run("2026-12")

    assert result["workflow_status"] == "FAILED"
    assert len(result["steps"]) == 1
    assert result["steps"][0]["status"] == "FAILED"
    assert reconciliation_called is False
    assert result["completed_at"] is not None


def test_reconciliation_failure_fails_workflow():
    """A reconciliation failure must fail the workflow."""

    def invoice_handler(event):
        return {"status": "SUCCESS"}

    def reconciliation_handler(event):
        return {
            "status": "FAILED",
            "reconciliation_status": "FAIL",
        }

    workflow = BillingWorkflow(
        invoice_handler=invoice_handler,
        reconciliation_handler=reconciliation_handler,
    )

    result = workflow.run("2026-12")

    assert result["workflow_status"] == "FAILED"
    assert len(result["steps"]) == 2
    assert result["steps"][0]["status"] == "SUCCESS"
    assert result["steps"][1]["status"] == "FAILED"
    assert result["completed_at"] is not None


def test_missing_billing_period_fails_workflow():
    """A missing billing period should stop execution."""

    handler_called = False

    def invoice_handler(event):
        nonlocal handler_called
        handler_called = True
        return {"status": "SUCCESS"}

    workflow = BillingWorkflow(
        invoice_handler=invoice_handler,
    )

    result = workflow.run("")

    assert result["workflow_status"] == "FAILED"
    assert result["error"] == "billing_period is required."
    assert result["steps"] == []
    assert result["completed_at"] is not None
    assert handler_called is False
