
import pytest

from src.scheduling.local_scheduler import LocalBillingScheduler


class FakeWorkflow:
    def __init__(self, status="SUCCEEDED", should_raise=False):
        self.status = status
        self.should_raise = should_raise

    def run(self, billing_period):
        if self.should_raise:
            raise RuntimeError("Workflow execution failed")

        return {
            "workflow_name": "TestBillingWorkflow",
            "billing_period": billing_period,
            "workflow_status": self.status,
        }


def test_scheduler_success(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(),
        db_path=tmp_path / "scheduler.db",
    )

    result = scheduler.run_once("2026-12")

    assert result["execution_status"] == "SUCCEEDED"
    assert result["billing_period"] == "2026-12"


def test_scheduler_workflow_failure(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(status="FAILED"),
        db_path=tmp_path / "scheduler.db",
    )

    result = scheduler.run_once("2026-12")

    assert result["execution_status"] == "FAILED"


def test_scheduler_handles_exception(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(should_raise=True),
        db_path=tmp_path / "scheduler.db",
    )

    result = scheduler.run_once("2026-12")

    assert result["execution_status"] == "FAILED"
    assert "error" in result


def test_scheduler_execution_history(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(),
        db_path=tmp_path / "scheduler.db",
    )

    scheduler.run_once("2026-12")
    scheduler.run_once("2026-12")

    history = scheduler.get_execution_history(limit=5)

    assert len(history) == 2
    assert history[0]["execution_status"] == "SUCCEEDED"


def test_scheduler_invalid_billing_period(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(),
        db_path=tmp_path / "scheduler.db",
    )

    with pytest.raises(ValueError):
        scheduler.run_once("December-2026")


def test_scheduler_invalid_history_limit(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(),
        db_path=tmp_path / "scheduler.db",
    )

    with pytest.raises(ValueError):
        scheduler.get_execution_history(limit=0)


def test_scheduler_execution_persisted_after_failure(tmp_path):
    scheduler = LocalBillingScheduler(
        workflow=FakeWorkflow(should_raise=True),
        db_path=tmp_path / "scheduler.db",
    )

    scheduler.run_once("2026-12")

    history = scheduler.get_execution_history()

    assert len(history) == 1
    assert history[0]["execution_status"] == "FAILED"
