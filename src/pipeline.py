"""CLI orchestration: extract -> transform -> load for one or more days.

Examples
--------
    python -m src.pipeline --date 2026-11-03
    python -m src.pipeline --start 2026-11-01 --end 2026-11-07
    set W4_MAX_ATTEMPTS=8 && python -m src.pipeline --date 2026-11-03
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

from .config import (
    API_URL,
    BACKOFF_BASE,
    BACKOFF_CAP,
    LOG_DIR,
    MAX_ATTEMPTS,
    PER_PAGE,
    PIPELINE_LOG,
)
from .extract import extract_day
from .load import load_day, snapshot
from .logging_setup import setup_logging
from .stats import DayStats, merge_totals
from .transform import transform_day


def daterange(start: str, end: str) -> list[str]:
    first = date.fromisoformat(start)
    last = date.fromisoformat(end)
    if last < first:
        raise ValueError("--end must be on or after --start")
    days = []
    current = first
    while current <= last:
        days.append(current.isoformat())
        current += timedelta(days=1)
    return days


def run_day(
    day: str,
    *,
    run_id: str,
    logger,
    session: requests.Session,
    per_page: int = PER_PAGE,
    max_attempts: int = MAX_ATTEMPTS,
    base: float = BACKOFF_BASE,
    cap: float = BACKOFF_CAP,
) -> tuple[dict, DayStats]:
    """Run all three stages for one day and return a JSON-safe summary."""
    stats = DayStats(day=day)
    started = time.perf_counter()

    logger.info("run=%s day=%s STAGE=extract START", run_id, day)
    extracted = extract_day(
        day,
        run_id=run_id,
        logger=logger,
        session=session,
        stats=stats,
        per_page=per_page,
        max_attempts=max_attempts,
        base=base,
        cap=cap,
    )

    logger.info("run=%s day=%s STAGE=transform START", run_id, day)
    transformed = transform_day(day, run_id=run_id, logger=logger)

    logger.info("run=%s day=%s STAGE=load START", run_id, day)
    loaded = load_day(day, run_id=run_id, logger=logger, stats=stats)

    stats.finish()
    elapsed = round(time.perf_counter() - started, 3)
    summary = {
        "run_id": run_id,
        "day": day,
        "city": extracted.city,
        "pages": extracted.pages,
        "records": extracted.records,
        "silver_path": transformed.silver_path,
        "gold_path": transformed.gold_path,
        "load": loaded.to_dict(),
        "elapsed_s": elapsed,
        "stats": stats.to_dict(),
    }
    logger.info("DAY_SUMMARY %s", json.dumps(summary, ensure_ascii=False))
    return summary, stats


def _print_table(summaries: list[dict]) -> None:
    header = (
        f"{'DAY':<12} {'PAGES':>5} {'RECORDS':>7} {'REQ':>5} "
        f"{'429':>4} {'503':>4} {'RETRY':>5} {'MAXWAIT':>8} {'ROWS':>5}"
    )
    print()
    print(header)
    print("-" * len(header))
    for item in summaries:
        stats = item["stats"]
        print(
            f"{item['day']:<12} {stats['pages']:>5} {stats['records']:>7} "
            f"{stats['requests']:>5} {stats['status_429']:>4} {stats['status_503']:>4} "
            f"{stats['retries']:>5} {stats['longest_wait_s']:>7.2f}s "
            f"{item['load']['rows']:>5}"
        )
    print("-" * len(header))
    print(
        f"{'TOTAL':<12} {sum(i['stats']['pages'] for i in summaries):>5} "
        f"{sum(i['stats']['records'] for i in summaries):>7} "
        f"{sum(i['stats']['requests'] for i in summaries):>5} "
        f"{sum(i['stats']['status_429'] for i in summaries):>4} "
        f"{sum(i['stats']['status_503'] for i in summaries):>4} "
        f"{sum(i['stats']['retries'] for i in summaries):>5} "
        f"{max((i['stats']['longest_wait_s'] for i in summaries), default=0):>7.2f}s"
    )
    print()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Week 4 resilient sensor pipeline")
    parser.add_argument("--date", action="append", help="YYYY-MM-DD (repeatable)")
    parser.add_argument("--start", help="first day, inclusive (YYYY-MM-DD)")
    parser.add_argument("--end", help="last day, inclusive (YYYY-MM-DD)")
    parser.add_argument("--per-page", type=int, default=PER_PAGE)
    parser.add_argument("--max-attempts", type=int, default=MAX_ATTEMPTS)
    parser.add_argument("--backoff-base", type=float, default=BACKOFF_BASE)
    parser.add_argument("--backoff-cap", type=float, default=BACKOFF_CAP)
    parser.add_argument("--log-file", default=str(PIPELINE_LOG))
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help="continue with the next day if one day fails after all retries",
    )
    args = parser.parse_args(argv)

    if args.date:
        days = args.date
    elif args.start and args.end:
        days = daterange(args.start, args.end)
    else:
        parser.error("use --date YYYY-MM-DD or --start ... --end ...")

    for day in days:
        date.fromisoformat(day)

    run_id = args.run_id or (
        f"run-{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"
    )
    logger = setup_logging(args.log_file)
    logger.info(
        "RUN_START %s",
        json.dumps(
            {
                "run_id": run_id,
                "days": days,
                "api_url": API_URL,
                "per_page": args.per_page,
                "max_attempts": args.max_attempts,
                "backoff_base_s": args.backoff_base,
                "backoff_cap_s": args.backoff_cap,
            },
            ensure_ascii=False,
        ),
    )

    summaries: list[dict] = []
    stats_objects: list[DayStats] = []
    failures: list[dict] = []
    session = requests.Session()
    session.headers.update({"User-Agent": "aztu-w4-2026201143/1.0"})

    try:
        for day in days:
            try:
                summary, stats = run_day(
                    day,
                    run_id=run_id,
                    logger=logger,
                    session=session,
                    per_page=args.per_page,
                    max_attempts=args.max_attempts,
                    base=args.backoff_base,
                    cap=args.backoff_cap,
                )
                summaries.append(summary)
                stats_objects.append(stats)
            except Exception as exc:  # noqa: BLE001 - logged with traceback
                logger.exception("run=%s day=%s FAILED: %s", run_id, day, exc)
                failures.append({"day": day, "error": f"{type(exc).__name__}: {exc}"})
                if not args.keep_going:
                    raise
    finally:
        session.close()

    totals = merge_totals(stats_objects)
    totals["run_id"] = run_id
    totals["days_requested"] = len(days)
    totals["failures"] = failures
    logger.info("RUN_SUMMARY %s", json.dumps(totals, ensure_ascii=False))

    gold = snapshot()
    logger.info("GOLD_SNAPSHOT %s", json.dumps(gold, ensure_ascii=False))

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    (LOG_DIR / f"run_summary_{run_id}.json").write_text(
        json.dumps({"totals": totals, "days": summaries, "gold": gold},
                   ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (LOG_DIR / "last_run_summary.json").write_text(
        json.dumps({"totals": totals, "days": summaries, "gold": gold},
                   ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    if summaries:
        _print_table(summaries)
    print(f"run_id       : {run_id}")
    print(f"gold rows    : {gold['total_rows']}")
    print(f"gold checksum: {gold['checksum']}")
    if gold["top_exceedance"]:
        top = gold["top_exceedance"]
        print(
            "top exceedance: "
            f"{top['sensor']} on {top['day']} -> {top['exceed_hours']} hours "
            f"(max pm25={top['max_pm25']})"
        )
    if failures:
        print(f"FAILED days  : {failures}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
