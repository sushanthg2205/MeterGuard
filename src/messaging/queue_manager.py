
"""MeterGuard local SQS-style persistent message queue."""

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

from src.common.logger import get_logger


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "messaging" / "messages.db"

SUCCESS_QUEUE = "billing_success"
ERROR_QUEUE = "billing_errors"

logger = get_logger(__name__)


def current_timestamp():
    """Return the current UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


class LocalMessageQueue:
    """SQLite-backed message queue simulating basic SQS operations."""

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
        """Create the persistent message table."""

        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    message_id TEXT PRIMARY KEY,
                    queue_name TEXT NOT NULL,
                    message_body TEXT NOT NULL,
                    message_status TEXT NOT NULL,
                    receive_attempts INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    received_at TEXT,
                    processed_at TEXT
                )
                """
            )

            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_messages_queue_status
                ON messages(queue_name, message_status)
                """
            )

            connection.commit()

        logger.info(
            "Message queue database initialized: %s",
            self.db_path,
        )

    def send_message(self, queue_name, message_body):
        """Add a message to a named queue."""

        if not queue_name:
            raise ValueError("queue_name is required.")

        if not isinstance(message_body, dict):
            raise ValueError("message_body must be a dictionary.")

        message_id = str(uuid.uuid4())
        created_at = current_timestamp()
        serialized_body = json.dumps(message_body)

        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO messages (
                    message_id,
                    queue_name,
                    message_body,
                    message_status,
                    receive_attempts,
                    created_at
                )
                VALUES (?, ?, ?, 'AVAILABLE', 0, ?)
                """,
                (
                    message_id,
                    queue_name,
                    serialized_body,
                    created_at,
                ),
            )
            connection.commit()

        logger.info(
            "Message sent: queue=%s message_id=%s",
            queue_name,
            message_id,
        )

        return {
            "message_id": message_id,
            "queue_name": queue_name,
            "message_status": "AVAILABLE",
            "created_at": created_at,
        }

    def receive_messages(self, queue_name, limit=10):
        """Receive available messages and mark them as processing."""

        if not queue_name:
            raise ValueError("queue_name is required.")

        if not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer.")

        received_messages = []
        received_at = current_timestamp()

        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")

            rows = connection.execute(
                """
                SELECT message_id, message_body, receive_attempts
                FROM messages
                WHERE queue_name = ?
                  AND message_status = 'AVAILABLE'
                ORDER BY created_at, message_id
                LIMIT ?
                """,
                (queue_name, limit),
            ).fetchall()

            for row in rows:
                connection.execute(
                    """
                    UPDATE messages
                    SET message_status = 'PROCESSING',
                        receive_attempts = receive_attempts + 1,
                        received_at = ?
                    WHERE message_id = ?
                    """,
                    (received_at, row["message_id"]),
                )

                received_messages.append(
                    {
                        "message_id": row["message_id"],
                        "queue_name": queue_name,
                        "message_body": json.loads(
                            row["message_body"]
                        ),
                        "message_status": "PROCESSING",
                        "receive_attempts": (
                            row["receive_attempts"] + 1
                        ),
                        "received_at": received_at,
                    }
                )

            connection.commit()

        logger.info(
            "Received %s messages from queue %s",
            len(received_messages),
            queue_name,
        )

        return received_messages

    def acknowledge_message(self, message_id):
        """Mark a successfully processed message as completed."""

        processed_at = current_timestamp()

        with self._connect() as connection:
            cursor = connection.execute(
                """
                UPDATE messages
                SET message_status = 'COMPLETED',
                    processed_at = ?
                WHERE message_id = ?
                  AND message_status = 'PROCESSING'
                """,
                (processed_at, message_id),
            )
            connection.commit()

            updated = cursor.rowcount

        if updated == 0:
            logger.warning(
                "Message could not be acknowledged: %s",
                message_id,
            )
            return False

        logger.info(
            "Message acknowledged: %s",
            message_id,
        )

        return True

    def requeue_message(self, message_id):
        """Return a processing message to the available queue."""

        with self._connect() as connection:
            cursor = connection.execute(
                """
                UPDATE messages
                SET message_status = 'AVAILABLE',
                    received_at = NULL
                WHERE message_id = ?
                  AND message_status = 'PROCESSING'
                """,
                (message_id,),
            )
            connection.commit()

            updated = cursor.rowcount

        if updated == 0:
            logger.warning(
                "Message could not be requeued: %s",
                message_id,
            )
            return False

        logger.info(
            "Message returned to queue: %s",
            message_id,
        )

        return True

    def get_queue_summary(self, queue_name):
        """Return message counts grouped by status."""

        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT message_status, COUNT(*) AS message_count
                FROM messages
                WHERE queue_name = ?
                GROUP BY message_status
                """,
                (queue_name,),
            ).fetchall()

        summary = {
            "queue_name": queue_name,
            "AVAILABLE": 0,
            "PROCESSING": 0,
            "COMPLETED": 0,
        }

        for row in rows:
            summary[row["message_status"]] = row["message_count"]

        summary["total_messages"] = sum(
            summary[status]
            for status in ("AVAILABLE", "PROCESSING", "COMPLETED")
        )

        return summary
