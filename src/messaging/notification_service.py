
"""MeterGuard local SNS-style notification service."""

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from src.common.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "messaging" / "notifications.db"

logger = get_logger(__name__)


def current_timestamp():
    """Return the current UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


class LocalNotificationService:
    """Persist notifications and simulate SNS publishing."""

    def __init__(self, db_path=None):
        self.db_path = Path(db_path or DEFAULT_DB_PATH)

        self.db_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        self._initialize_database()

    def _connect(self):
        """Create a database connection."""

        connection = sqlite3.connect(
            str(self.db_path),
            timeout=30,
        )
        connection.row_factory = sqlite3.Row
        return connection

    def _initialize_database(self):
        """Create the notification history table."""

        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS notifications (
                    notification_id TEXT PRIMARY KEY,
                    topic_name TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    message TEXT NOT NULL,
                    notification_status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            connection.commit()

        logger.info(
            "Notification database initialized: %s",
            self.db_path,
        )

    def publish(self, topic_name, subject, message):
        """Publish and persist a notification."""

        if not topic_name:
            raise ValueError("topic_name is required.")

        if not subject:
            raise ValueError("subject is required.")

        if isinstance(message, dict):
            message = json.dumps(message, indent=4)

        if not isinstance(message, str) or not message.strip():
            raise ValueError("message must be a non-empty string.")

        notification_id = str(uuid.uuid4())
        created_at = current_timestamp()

        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO notifications (
                    notification_id,
                    topic_name,
                    subject,
                    message,
                    notification_status,
                    created_at
                )
                VALUES (?, ?, ?, ?, 'PUBLISHED', ?)
                """,
                (
                    notification_id,
                    topic_name,
                    subject,
                    message,
                    created_at,
                ),
            )
            connection.commit()

        logger.info(
            "Notification published: topic=%s id=%s",
            topic_name,
            notification_id,
        )

        return {
            "notification_id": notification_id,
            "topic_name": topic_name,
            "subject": subject,
            "notification_status": "PUBLISHED",
            "created_at": created_at,
        }

    def get_notifications(self, topic_name=None):
        """Retrieve notification history."""

        with self._connect() as connection:
            if topic_name:
                rows = connection.execute(
                    """
                    SELECT *
                    FROM notifications
                    WHERE topic_name = ?
                    ORDER BY created_at DESC
                    """,
                    (topic_name,),
                ).fetchall()
            else:
                rows = connection.execute(
                    """
                    SELECT *
                    FROM notifications
                    ORDER BY created_at DESC
                    """
                ).fetchall()

        return [dict(row) for row in rows]

    def get_notification_summary(self):
        """Return notification counts by topic."""

        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT
                    topic_name,
                    COUNT(*) AS notification_count
                FROM notifications
                GROUP BY topic_name
                ORDER BY topic_name
                """
            ).fetchall()

        return {
            row["topic_name"]: row["notification_count"]
            for row in rows
        }
