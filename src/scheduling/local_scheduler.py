
import json
import logging
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from config.settings import PROJECT_ROOT
from src.orchestration.billing_workflow import BillingWorkflow

logger = logging.getLogger(__name__)


class LocalBillingScheduler:
    """Local interval-based scheduler inspired by AWS EventBridge."""

    def __init__(
        self,
        workflow: Optional[Any] = None,
        db_path: Optional[Path] = None,
    ) -> None:
        self.workflow = workflow or BillingWorkflow()
        self.db_path = Path(
            db_path or PROJECT_ROOT / "data" / "scheduler" / "scheduler.db"
        )
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize_database()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(str(self.db_path))
        connection.row_factory = sqlite3.Row
        return connection

    def _initialize_database(self) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_executions (
                    execution_id TEXT PRIMARY KEY,
                    schedule_name TEXT NOT NULL,
                    billing_period TEXT NOT NULL,
                    execution_status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT NOT NULL,
                    result_json TEXT NOT NULL
                )
                """
            )

    @staticmethod
    def _validate_billing_period(billing_period: str) -> None:
        try:
            datetime.strptime(billing_period, "%Y-%m")
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "billing_period must use YYYY-MM format."
            ) from exc

    def run_once(
        self,
        billing_period: str,
        schedule_name: str = "meterguard-monthly-billing",
    ) -> Dict[str, Any]:
        """Execute the billing workflow once and persist its result."""
        self._validate_billing_period(billing_period)

        execution_id = str(uuid.uuid4())
        started_at = datetime.now(timezone.utc).isoformat()

        try:
            workflow_result = self.workflow.run(billing_period)
            workflow_status = workflow_result.get(
    "workflow_status",
    workflow_result.get("status", "UNKNOWN")
)
            result = {
                "execution_id": execution_id,
                "schedule_name": schedule_name,
                "billing_period": billing_period,
                "execution_status": workflow_status,
                "workflow_result": workflow_result,
            }
        except Exception as exc:
            logger.exception("Scheduled billing workflow failed")
            result = {
                "execution_id": execution_id,
                "schedule_name": schedule_name,
                "billing_period": billing_period,
                "execution_status": "FAILED",
                "error": str(exc),
            }

        completed_at = datetime.now(timezone.utc).isoformat()

        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO scheduler_executions (
                    execution_id,
                    schedule_name,
                    billing_period,
                    execution_status,
                    started_at,
                    completed_at,
                    result_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    execution_id,
                    schedule_name,
                    billing_period,
                    result["execution_status"],
                    started_at,
                    completed_at,
                    json.dumps(result, default=str),
                ),
            )

        logger.info(
            "Scheduled execution %s completed with status %s",
            execution_id,
            result["execution_status"],
        )
        return result

    def get_execution_history(self, limit: int = 20) -> list:
        """Return the most recent scheduler executions."""
        if limit <= 0:
            raise ValueError("limit must be greater than zero.")

        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT *
                FROM scheduler_executions
                ORDER BY started_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()

        return [
            {
                "execution_id": row["execution_id"],
                "schedule_name": row["schedule_name"],
                "billing_period": row["billing_period"],
                "execution_status": row["execution_status"],
                "started_at": row["started_at"],
                "completed_at": row["completed_at"],
                "result": json.loads(row["result_json"]),
            }
            for row in rows
        ]

    def run_forever(
        self,
        billing_period: str,
        interval_seconds: int,
        max_runs: Optional[int] = None,
    ) -> None:
        """Run repeatedly at a fixed interval until interrupted."""
        self._validate_billing_period(billing_period)

        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be greater than zero.")

        if max_runs is not None and max_runs <= 0:
            raise ValueError("max_runs must be greater than zero.")

        run_count = 0

        try:
            while max_runs is None or run_count < max_runs:
                self.run_once(billing_period)
                run_count += 1

                if max_runs is None or run_count < max_runs:
                    time.sleep(interval_seconds)
        except KeyboardInterrupt:
            logger.info("Scheduler stopped by user.")
