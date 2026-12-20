"""Idempotent gold load (SQLite ``INSERT ... ON CONFLICT``).

The natural key is ``(sensor, day)``.  A re-run of the same day updates the
same rows instead of appending duplicates, so ``COUNT(*)`` stays constant.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd

from .config import DB_PATH, GOLD_DIR
from .stats import DayStats, utc_now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS gold_sensor_day (
    sensor       TEXT    NOT NULL,
    day          TEXT    NOT NULL,
    city         TEXT    NOT NULL,
    avg_temp_c   REAL    NOT NULL,
    max_pm25     REAL    NOT NULL,
    exceed_hours INTEGER NOT NULL CHECK (exceed_hours >= 0),
    readings     INTEGER NOT NULL CHECK (readings > 0),
    updated_at   TEXT    NOT NULL,
    PRIMARY KEY (sensor, day)
);

CREATE INDEX IF NOT EXISTS idx_gold_sensor_day_day
    ON gold_sensor_day (day);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id         TEXT NOT NULL,
    day            TEXT NOT NULL,
    loaded_at      TEXT NOT NULL,
    rows           INTEGER NOT NULL,
    requests       INTEGER,
    status_429     INTEGER,
    status_503     INTEGER,
    retries        INTEGER,
    longest_wait_s REAL,
    PRIMARY KEY (run_id, day)
);
"""

UPSERT = """
INSERT INTO gold_sensor_day
    (sensor, day, city, avg_temp_c, max_pm25, exceed_hours, readings, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(sensor, day) DO UPDATE SET
    city         = excluded.city,
    avg_temp_c   = excluded.avg_temp_c,
    max_pm25     = excluded.max_pm25,
    exceed_hours = excluded.exceed_hours,
    readings     = excluded.readings,
    updated_at   = excluded.updated_at
"""


@dataclass
class LoadResult:
    day: str
    rows: int
    count_before: int
    count_after: int
    day_count_before: int
    day_count_after: int
    checksum_before: str
    checksum_after: str
    unchanged: bool

    def to_dict(self) -> dict:
        return {
            "day": self.day,
            "rows": self.rows,
            "count_before": self.count_before,
            "count_after": self.count_after,
            "day_count_before": self.day_count_before,
            "day_count_after": self.day_count_after,
            "checksum_before": self.checksum_before,
            "checksum_after": self.checksum_after,
            "unchanged": self.unchanged,
        }


def _validate_day(day: str) -> str:
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError(f"day must be YYYY-MM-DD, got {day!r}")
    return day


def connect(db_path: Path = DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.executescript(SCHEMA)
    conn.commit()
    return conn


def _count(conn: sqlite3.Connection, day: str | None = None) -> int:
    if day is None:
        return int(conn.execute("SELECT COUNT(*) FROM gold_sensor_day").fetchone()[0])
    return int(
        conn.execute("SELECT COUNT(*) FROM gold_sensor_day WHERE day = ?", (day,)).fetchone()[0]
    )


def _checksum(conn: sqlite3.Connection, day: str | None = None) -> str:
    """Stable fingerprint of the *values*, excluding ``updated_at``."""
    where = "WHERE day = ?" if day else ""
    params = (day,) if day else ()
    row = conn.execute(
        f"""
        SELECT COUNT(*),
               COALESCE(SUM(exceed_hours), 0),
               COALESCE(ROUND(SUM(avg_temp_c), 6), 0),
               COALESCE(ROUND(SUM(max_pm25), 6), 0),
               COALESCE(SUM(readings), 0)
        FROM gold_sensor_day
        {where}
        """,
        params,
    ).fetchone()
    payload = "|".join(str(value) for value in row).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:16]


def load_day(
    day: str,
    *,
    run_id: str,
    logger,
    stats: DayStats | None = None,
    db_path: Path = DB_PATH,
) -> LoadResult:
    day = _validate_day(day)
    gold_path = GOLD_DIR / f"day={day}" / "gold.parquet"
    if not gold_path.exists():
        raise FileNotFoundError(
            f"Missing gold partition {gold_path}. Run transform first."
        )

    gold = pd.read_parquet(gold_path)
    required = {"sensor", "day", "city", "avg_temp_c", "max_pm25", "exceed_hours", "readings"}
    missing = required - set(gold.columns)
    if missing:
        raise ValueError(f"{gold_path} is missing columns: {sorted(missing)}")
    if (gold["day"].astype(str) != day).any():
        raise ValueError(f"{gold_path} contains rows for another day")

    conn = connect(db_path)
    try:
        count_before = _count(conn)
        day_count_before = _count(conn, day)
        checksum_before = _checksum(conn, day)

        now = utc_now_iso()
        rows = [
            (
                str(row.sensor),
                str(row.day),
                str(row.city),
                float(row.avg_temp_c),
                float(row.max_pm25),
                int(row.exceed_hours),
                int(row.readings),
                now,
            )
            for row in gold.itertuples(index=False)
        ]

        with conn:
            conn.executemany(UPSERT, rows)
            conn.execute(
                """
                INSERT INTO pipeline_runs
                    (run_id, day, loaded_at, rows, requests, status_429,
                     status_503, retries, longest_wait_s)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, day) DO UPDATE SET
                    loaded_at      = excluded.loaded_at,
                    rows           = excluded.rows,
                    requests       = excluded.requests,
                    status_429     = excluded.status_429,
                    status_503     = excluded.status_503,
                    retries        = excluded.retries,
                    longest_wait_s = excluded.longest_wait_s
                """,
                (
                    run_id,
                    day,
                    now,
                    len(rows),
                    stats.requests if stats else None,
                    stats.status_429 if stats else None,
                    stats.status_503 if stats else None,
                    stats.retries if stats else None,
                    stats.longest_wait_s if stats else None,
                ),
            )

        count_after = _count(conn)
        day_count_after = _count(conn, day)
        checksum_after = _checksum(conn, day)
    finally:
        conn.close()

    unchanged = day_count_before == day_count_after and checksum_before == checksum_after
    result = LoadResult(
        day=day,
        rows=len(rows),
        count_before=count_before,
        count_after=count_after,
        day_count_before=day_count_before,
        day_count_after=day_count_after,
        checksum_before=checksum_before,
        checksum_after=checksum_after,
        unchanged=unchanged,
    )

    logger.info(
        "LOAD_SUMMARY %s",
        json.dumps(
            {
                **result.to_dict(),
                "table": "gold_sensor_day",
                "conflict_key": ["sensor", "day"],
                "db": str(db_path),
            },
            ensure_ascii=False,
        ),
    )
    return result


def day_snapshot(day: str, db_path: Path = DB_PATH) -> dict:
    """Count + value checksum for one day, used by the idempotency proof."""
    day = _validate_day(day)
    conn = connect(db_path)
    try:
        rows = _count(conn, day)
        top = conn.execute(
            """
            SELECT sensor, exceed_hours, max_pm25
            FROM gold_sensor_day
            WHERE day = ?
            ORDER BY exceed_hours DESC, max_pm25 DESC
            LIMIT 1
            """,
            (day,),
        ).fetchone()
        return {
            "day": day,
            "rows": rows,
            "checksum": _checksum(conn, day),
            "top_exceedance": dict(top) if top else None,
        }
    finally:
        conn.close()


def snapshot(db_path: Path = DB_PATH) -> dict:
    """Read-only snapshot used by the idempotency proof and the report."""
    conn = connect(db_path)
    try:
        total = _count(conn)
        by_day = {
            row["day"]: row["n"]
            for row in conn.execute(
                "SELECT day, COUNT(*) AS n FROM gold_sensor_day GROUP BY day ORDER BY day"
            )
        }
        top = conn.execute(
            """
            SELECT sensor, day, exceed_hours, max_pm25, avg_temp_c
            FROM gold_sensor_day
            ORDER BY exceed_hours DESC, max_pm25 DESC
            LIMIT 1
            """
        ).fetchone()
        return {
            "total_rows": total,
            "rows_by_day": by_day,
            "checksum": _checksum(conn),
            "top_exceedance": dict(top) if top else None,
        }
    finally:
        conn.close()
