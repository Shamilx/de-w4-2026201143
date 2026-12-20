"""Print the gold table for the report and screenshots."""
from __future__ import annotations

import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "gold" / "warehouse.db"


def main() -> None:
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    total = conn.execute("SELECT COUNT(*) FROM gold_sensor_day").fetchone()[0]
    print(f"gold_sensor_day rows = {total}")
    print()
    print(f"{'DAY':<12} {'SENSOR':<8} {'AVG_T':>7} {'MAX_PM25':>9} {'>35 h':>6} {'READS':>5}")
    print("-" * 55)
    for row in conn.execute(
        """
        SELECT day, sensor, avg_temp_c, max_pm25, exceed_hours, readings
        FROM gold_sensor_day
        ORDER BY day, sensor
        """
    ):
        print(
            f"{row['day']:<12} {row['sensor']:<8} {row['avg_temp_c']:>7.2f} "
            f"{row['max_pm25']:>9.2f} {row['exceed_hours']:>6d} {row['readings']:>5d}"
        )
    print()
    print("Top exceedance:")
    for row in conn.execute(
        """
        SELECT sensor, day, exceed_hours, max_pm25, avg_temp_c
        FROM gold_sensor_day
        ORDER BY exceed_hours DESC, max_pm25 DESC
        LIMIT 5
        """
    ):
        print(
            f"  {row['sensor']} {row['day']} -> {row['exceed_hours']} h "
            f"(max pm25={row['max_pm25']}, avg temp={row['avg_temp_c']})"
        )
    conn.close()


if __name__ == "__main__":
    main()
