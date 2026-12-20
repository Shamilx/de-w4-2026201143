"""File + console logging used by every stage and by the Airflow DAG."""
from __future__ import annotations

import logging
import sys
from pathlib import Path

from .config import LOG_DIR, PIPELINE_LOG


def setup_logging(log_file: Path | str | None = None, level: int = logging.INFO) -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    path = Path(log_file) if log_file else PIPELINE_LOG

    logger = logging.getLogger("w4")
    logger.setLevel(level)
    logger.handlers.clear()
    logger.propagate = False

    fmt = logging.Formatter(
        fmt="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = logging.FileHandler(path, encoding="utf-8")
    file_handler.setFormatter(fmt)
    logger.addHandler(file_handler)

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    logger.addHandler(console)

    return logger
