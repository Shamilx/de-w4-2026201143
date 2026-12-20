"""Central configuration.

Every retry knob can be overridden with an environment variable so that the
oral defence can change the policy without editing code, e.g.

    set W4_MAX_ATTEMPTS=8
    set W4_BACKOFF_BASE=0.5
    set W4_BACKOFF_CAP=10
    python -m src.pipeline --date 2026-11-03
"""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
DB_PATH = GOLD_DIR / "warehouse.db"

LOG_DIR = PROJECT_ROOT / "logs"
PIPELINE_LOG = LOG_DIR / "pipeline.log"

API_URL = os.getenv("W4_API_URL", "http://localhost:8000/v1/readings")
STUDENT_ID = os.getenv("W4_STUDENT_ID", "2026201143")
STUDENT_NAME = "Shamil Shamiyev"
GROUP = "M656A1"

# Pagination / retry policy (defaults are documented in DECISIONS.md).
PER_PAGE = int(os.getenv("W4_PER_PAGE", "20"))
MAX_ATTEMPTS = int(os.getenv("W4_MAX_ATTEMPTS", "6"))
BACKOFF_BASE = float(os.getenv("W4_BACKOFF_BASE", "1.0"))
BACKOFF_CAP = float(os.getenv("W4_BACKOFF_CAP", "30.0"))
REQUEST_TIMEOUT = (3.05, 10.0)  # (connect, read) seconds

RETRY_STATUSES = {429, 500, 502, 503, 504}
