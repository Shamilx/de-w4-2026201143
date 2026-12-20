"""Per-day counters that end up in logs/pipeline.log and REPORT.md."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class DayStats:
    day: str
    requests: int = 0
    status_200: int = 0
    status_429: int = 0
    status_503: int = 0
    status_other: int = 0
    network_errors: int = 0
    retries: int = 0
    pages: int = 0
    records: int = 0
    waits_s: list[float] = field(default_factory=list)
    started_at: str = field(default_factory=utc_now_iso)
    finished_at: str = ""

    @property
    def longest_wait_s(self) -> float:
        return round(max(self.waits_s, default=0.0), 3)

    def finish(self) -> "DayStats":
        self.finished_at = utc_now_iso()
        return self

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["longest_wait_s"] = self.longest_wait_s
        # Keep the JSON line readable: round every wait and keep the max only.
        data["waits_s"] = [round(w, 3) for w in self.waits_s]
        return data


def merge_totals(day_stats: list[DayStats]) -> dict[str, Any]:
    """Aggregate a list of day counters for the RUN_SUMMARY log line."""
    waits = [w for s in day_stats for w in s.waits_s]
    return {
        "days": len(day_stats),
        "requests": sum(s.requests for s in day_stats),
        "status_200": sum(s.status_200 for s in day_stats),
        "status_429": sum(s.status_429 for s in day_stats),
        "status_503": sum(s.status_503 for s in day_stats),
        "status_other": sum(s.status_other for s in day_stats),
        "network_errors": sum(s.network_errors for s in day_stats),
        "retries": sum(s.retries for s in day_stats),
        "pages": sum(s.pages for s in day_stats),
        "records": sum(s.records for s in day_stats),
        "longest_wait_s": round(max(waits, default=0.0), 3),
        "total_wait_s": round(sum(waits), 3),
    }
