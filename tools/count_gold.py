"""Print COUNT(*) for the gold table — used in the idempotency screenshot."""
from __future__ import annotations

import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "gold" / "warehouse.db"


def main() -> None:
    conn = sqlite3.connect(DB)
    total = conn.execute("SELECT COUNT(*) FROM gold_sensor_day").fetchone()[0]
    print(f"COUNT(*) = {total}")
    rows = conn.execute(
        "SELECT day, COUNT(*) FROM gold_sensor_day GROUP BY day ORDER BY day"
    ).fetchall()
    print("per day  : " + ", ".join(f"{day}={count}" for day, count in rows))
    conn.close()


if __name__ == "__main__":
    main()
