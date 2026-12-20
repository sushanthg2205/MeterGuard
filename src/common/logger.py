import logging
from pathlib import Path

from config.settings import settings
from src.common.constants import LOG_FORMAT


def get_logger(name: str) -> logging.Logger:
    """Create and return a configured application logger."""

    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    log_level = getattr(
        logging,
        settings.LOG_LEVEL.upper(),
        logging.INFO
    )

    logger.setLevel(log_level)
    logger.propagate = False

    formatter = logging.Formatter(LOG_FORMAT)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)

    logger.addHandler(console_handler)

    Path(settings.LOG_PATH).mkdir(
        parents=True,
        exist_ok=True
    )

    file_handler = logging.FileHandler(
        Path(settings.LOG_PATH) / "meterguard.log",
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger
