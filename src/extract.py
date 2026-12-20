"""Bronze layer: download every page and keep the untouched response bytes."""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import requests

from .api_client import iter_pages
from .config import (
    API_URL,
    BACKOFF_BASE,
    BACKOFF_CAP,
    BRONZE_DIR,
    MAX_ATTEMPTS,
    PER_PAGE,
    STUDENT_ID,
)
from .stats import DayStats, utc_now_iso


@dataclass
class ExtractResult:
    day: str
    city: str
    pages: int
    records: int
    bronze_dir: str
    stats: DayStats

    def to_dict(self) -> dict:
        return {
            "day": self.day,
            "city": self.city,
            "pages": self.pages,
            "records": self.records,
            "bronze_dir": self.bronze_dir,
            "stats": self.stats.to_dict(),
        }


def _validate_day(day: str) -> str:
    parsed = date.fromisoformat(day)
    if parsed.isoformat() != day:
        raise ValueError(f"day must be YYYY-MM-DD, got {day!r}")
    return day


def _atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def extract_day(
    day: str,
    *,
    run_id: str,
    logger,
    session: requests.Session | None = None,
    stats: DayStats | None = None,
    per_page: int = PER_PAGE,
    max_attempts: int = MAX_ATTEMPTS,
    base: float = BACKOFF_BASE,
    cap: float = BACKOFF_CAP,
) -> ExtractResult:
    """Extract one day into ``data/bronze/<day>/page_<n>.json``.

    Re-running the same day overwrites each page atomically and removes stale
    pages, so bronze is a *replace* operation rather than an append.
    """
    day = _validate_day(day)
    stats = stats or DayStats(day=day)
    out_dir = BRONZE_DIR / day
    out_dir.mkdir(parents=True, exist_ok=True)

    if session is None:
        session = requests.Session()
        session.headers.update({"User-Agent": f"aztu-w4-{STUDENT_ID}/1.0"})

    city: str | None = None
    page_count = 0
    total_items = 0
    page_manifest: list[dict] = []

    for result in iter_pages(
        day,
        session=session,
        logger=logger,
        stats=stats,
        run_id=run_id,
        per_page=per_page,
        max_attempts=max_attempts,
        base=base,
        cap=cap,
    ):
        payload_city = result.payload.get("city")
        if city is None:
            city = payload_city
        elif payload_city != city:
            logger.warning(
                "run=%s day=%s page=%d city_changed old=%s new=%s",
                run_id, day, result.page, city, payload_city,
            )

        page_count += 1
        items = result.payload["items"]
        total_items += len(items)

        path = out_dir / f"page_{result.page:03d}.json"
        _atomic_write(path, result.raw)
        page_manifest.append(
            {
                "page": result.page,
                "file": path.name,
                "bytes": len(result.raw),
                "sha256": hashlib.sha256(result.raw).hexdigest(),
                "items": len(items),
            }
        )

    # If a previous run saw more pages, do not let stale files leak into
    # transform.  This keeps the bronze partition a faithful snapshot.
    for stale in out_dir.glob("page_*.json"):
        try:
            number = int(stale.stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        if number > page_count:
            stale.unlink()
            logger.warning("run=%s day=%s removed_stale_page=%s", run_id, day, stale.name)

    manifest = {
        "day": day,
        "city": city,
        "source": API_URL,
        "student_id": STUDENT_ID,
        "per_page": per_page,
        "pages": page_count,
        "records": total_items,
        "extracted_at": utc_now_iso(),
        "page_files": page_manifest,
    }
    _atomic_write(
        out_dir / "_manifest.json",
        json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8"),
    )

    logger.info(
        "EXTRACT_SUMMARY %s",
        json.dumps(
            {
                "day": day,
                "city": city,
                "pages": page_count,
                "records": total_items,
                "requests": stats.requests,
                "status_429": stats.status_429,
                "status_503": stats.status_503,
                "retries": stats.retries,
                "longest_wait_s": stats.longest_wait_s,
            },
            ensure_ascii=False,
        ),
    )
    return ExtractResult(
        day=day,
        city=city or "unknown",
        pages=page_count,
        records=total_items,
        bronze_dir=str(out_dir),
        stats=stats,
    )
