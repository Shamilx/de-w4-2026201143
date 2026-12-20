"""Silver and gold transformations.

Silver : one typed Parquet partition per day, one row per sensor-hour.
Gold   : one row per (sensor, day) with the three required metrics.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd

from .config import BRONZE_DIR, GOLD_DIR, SILVER_DIR

REQUIRED_COLUMNS = {"sensor", "city", "ts", "temp_c", "pm25"}
PM25_THRESHOLD = 35.0


@dataclass
class TransformResult:
    day: str
    silver_path: str
    gold_path: str
    rows: int
    sensors: int
    city: str

    def to_dict(self) -> dict:
        return {
            "day": self.day,
            "silver_path": self.silver_path,
            "gold_path": self.gold_path,
            "rows": self.rows,
            "sensors": self.sensors,
            "city": self.city,
        }


def _validate_day(day: str) -> str:
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError(f"day must be YYYY-MM-DD, got {day!r}")
    return day


def _atomic_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        df.to_parquet(tmp, engine="pyarrow", index=False, compression="snappy")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def read_bronze(day: str, logger=None) -> pd.DataFrame:
    files = sorted((BRONZE_DIR / day).glob("page_*.json"))
    if not files:
        raise FileNotFoundError(
            f"No bronze pages for {day}. Run extract first: "
            f"python -m src.pipeline --date {day}"
        )

    records: list[dict] = []
    for path in files:
        payload = json.loads(path.read_text(encoding="utf-8"))
        items = payload.get("items", [])
        if not isinstance(items, list):
            raise ValueError(f"{path}: 'items' is not a list")
        records.extend(items)

    df = pd.DataFrame(records)
    if df.empty:
        raise ValueError(f"Bronze for {day} contains zero readings")

    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Bronze for {day} is missing columns: {sorted(missing)}")

    df = df[["sensor", "city", "ts", "temp_c", "pm25"]].copy()
    df["sensor"] = df["sensor"].astype("string")
    df["city"] = df["city"].astype("string")
    df["ts"] = pd.to_datetime(df["ts"], format="%Y-%m-%dT%H:%M:%S", errors="raise")
    df["temp_c"] = pd.to_numeric(df["temp_c"], errors="raise").astype("float32")
    df["pm25"] = pd.to_numeric(df["pm25"], errors="raise").astype("float32")
    df["day"] = df["ts"].dt.strftime("%Y-%m-%d")

    if df[["sensor", "city", "ts", "temp_c", "pm25"]].isna().any().any():
        raise ValueError(f"Bronze for {day} contains null values")

    wrong_day = df.loc[df["day"] != day]
    if not wrong_day.empty:
        raise ValueError(
            f"Bronze for {day} contains {len(wrong_day)} rows with another day"
        )

    before = len(df)
    df = (
        df.drop_duplicates(subset=["sensor", "ts"], keep="last")
        .sort_values(["sensor", "ts"])
        .reset_index(drop=True)
    )
    if len(df) != before:
        # This is not expected from the mock API, but the pipeline stays safe
        # if an upstream retry ever delivers a page twice.
        message = f"dropped {before - len(df)} duplicate sensor-hour rows for {day}"
        if logger is not None:
            logger.warning(message)
        else:
            print(f"WARNING: {message}")

    return df


def build_gold(df: pd.DataFrame) -> pd.DataFrame:
    working = df.copy()
    working["exceeds"] = (working["pm25"] > PM25_THRESHOLD).astype("int64")

    gold = (
        working.groupby(["sensor", "day"], as_index=False)
        .agg(
            city=("city", "first"),
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            exceed_hours=("exceeds", "sum"),
            readings=("pm25", "size"),
        )
        .reset_index(drop=True)
    )

    gold["avg_temp_c"] = gold["avg_temp_c"].astype("float64").round(2)
    gold["max_pm25"] = gold["max_pm25"].astype("float64").round(2)
    gold["exceed_hours"] = gold["exceed_hours"].astype("int64")
    gold["readings"] = gold["readings"].astype("int64")
    gold["sensor"] = gold["sensor"].astype("string")
    gold["day"] = gold["day"].astype("string")
    gold["city"] = gold["city"].astype("string")

    return gold[["sensor", "day", "city", "avg_temp_c", "max_pm25", "exceed_hours", "readings"]]


def transform_day(day: str, *, run_id: str, logger) -> TransformResult:
    day = _validate_day(day)
    df = read_bronze(day, logger=logger)

    silver_path = SILVER_DIR / f"day={day}" / "readings.parquet"
    _atomic_parquet(df, silver_path)

    gold = build_gold(df)
    gold_path = GOLD_DIR / f"day={day}" / "gold.parquet"
    _atomic_parquet(gold, gold_path)

    sensors = int(gold["sensor"].nunique())
    city = str(gold["city"].iloc[0]) if not gold.empty else "unknown"

    logger.info(
        "TRANSFORM_SUMMARY %s",
        json.dumps(
            {
                "day": day,
                "rows": len(df),
                "sensors": sensors,
                "gold_rows": len(gold),
                "city": city,
                "silver": str(silver_path),
                "gold": str(gold_path),
            },
            ensure_ascii=False,
        ),
    )
    return TransformResult(
        day=day,
        silver_path=str(silver_path),
        gold_path=str(gold_path),
        rows=len(df),
        sensors=sensors,
        city=city,
    )
