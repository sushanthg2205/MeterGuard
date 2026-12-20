"""Common utility functions for MeterGuard."""

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Union


def generate_id(prefix: str = "ID") -> str:
    """Generate a unique identifier."""
    return "{}_{}".format(prefix, uuid.uuid4().hex[:12].upper())


def current_timestamp() -> str:
    """Return current UTC timestamp."""
    return datetime.now(timezone.utc).isoformat()


def create_directory(path: Union[str, Path]) -> Path:
    """Create directory if it does not exist."""
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def write_jsonl(
    records: list,
    file_path: Union[str, Path]
) -> int:
    """Write records to a JSON Lines file."""

    path = Path(file_path)
    create_directory(path.parent)

    with path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(
                json.dumps(record, ensure_ascii=False, default=str)
                + "\n"
            )

    return len(records)


def read_jsonl(file_path: Union[str, Path]) -> list:
    """Read records from a JSON Lines file."""

    path = Path(file_path)

    if not path.exists():
        return []

    records = []

    with path.open("r", encoding="utf-8") as file:
        for line in file:
            if line.strip():
                records.append(json.loads(line))

    return records
