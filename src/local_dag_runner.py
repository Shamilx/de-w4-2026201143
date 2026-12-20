"""Local stand-in for ``airflow dags backfill``.

The Airflow DAG in ``dags/week4_2026201143.py`` calls exactly the same three
functions.  This runner exists so the pipeline can also be demonstrated on a
machine without Docker/Airflow: it performs one *DAG run* per day, applies
task-level retries, and writes the same kind of run metadata that the Airflow
UI would show.
"""
from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

from .config import BACKOFF_BASE, BACKOFF_CAP, LOG_DIR, MAX_ATTEMPTS, PER_PAGE
from .extract import extract_day
from .load import load_day
from .logging_setup import setup_logging
from .pipeline import daterange
from .stats import DayStats, utc_now_iso
from .transform import transform_day

DAG_ID = "week4_2026201143"


def _with_retries(
    task_name: str,
    day: str,
    fn,
    *,
    logger,
    retries: int,
    retry_delay: float,
    run_id: str,
):
    last_error: Exception | None = None
    for attempt in range(1, retries + 2):
        try:
            logger.info(
                "dag=%s run=%s day=%s task=%s attempt=%d START",
                DAG_ID, run_id, day, task_name, attempt,
            )
            value = fn()
            logger.info(
                "dag=%s run=%s day=%s task=%s attempt=%d SUCCESS",
                DAG_ID, run_id, day, task_name, attempt,
            )
            return value, attempt
        except Exception as exc:  # noqa: BLE001 - task boundary
            last_error = exc
            if attempt > retries:
                break
            wait = min(60.0, retry_delay * (2 ** (attempt - 1)))
            wait += random.uniform(0, wait * 0.25)
            logger.warning(
                "dag=%s run=%s day=%s task=%s attempt=%d FAILED error=%s retry_in=%.1fs",
                DAG_ID, run_id, day, task_name, attempt, exc, wait,
            )
            time.sleep(wait)
    raise RuntimeError(f"task={task_name} day={day} failed: {last_error}") from last_error


def run_dag_day(
    day: str,
    *,
    logger,
    session: requests.Session,
    retries: int,
    retry_delay: float,
) -> dict:
    run_id = f"scheduled__{day}T00:00:00+00:00__{uuid.uuid4().hex[:8]}"
    started_at = utc_now_iso()
    stats = DayStats(day=day)
    tasks: dict[str, dict] = {}
    state = "success"
    error = None

    try:
        extracted, attempts = _with_retries(
            "extract", day,
            lambda: extract_day(
                day,
                run_id=run_id,
                logger=logger,
                session=session,
                stats=stats,
                per_page=PER_PAGE,
                max_attempts=MAX_ATTEMPTS,
                base=BACKOFF_BASE,
                cap=BACKOFF_CAP,
            ),
            logger=logger, retries=retries, retry_delay=retry_delay, run_id=run_id,
        )
        tasks["extract"] = {"state": "success", "attempts": attempts, "pages": extracted.pages,
                            "records": extracted.records}

        transformed, attempts = _with_retries(
            "transform", day,
            lambda: transform_day(day, run_id=run_id, logger=logger),
            logger=logger, retries=retries, retry_delay=retry_delay, run_id=run_id,
        )
        tasks["transform"] = {"state": "success", "attempts": attempts,
                              "rows": transformed.rows, "sensors": transformed.sensors}

        loaded, attempts = _with_retries(
            "load", day,
            lambda: load_day(day, run_id=run_id, logger=logger, stats=stats),
            logger=logger, retries=retries, retry_delay=retry_delay, run_id=run_id,
        )
        tasks["load"] = {"state": "success", "attempts": attempts,
                         "rows": loaded.rows, "unchanged": loaded.unchanged}
    except Exception as exc:  # noqa: BLE001 - DAG run boundary
        state = "failed"
        error = f"{type(exc).__name__}: {exc}"
        logger.exception("dag=%s run=%s day=%s RUN_FAILED %s", DAG_ID, run_id, day, error)

    stats.finish()
    finished_at = utc_now_iso()
    result = {
        "dag_id": DAG_ID,
        "run_id": run_id,
        "day": day,
        "logical_date": f"{day}T00:00:00+00:00",
        "state": state,
        "started_at": started_at,
        "finished_at": finished_at,
        "tasks": tasks,
        "error": error,
        "stats": stats.to_dict(),
    }
    if state == "success":
        logger.info(
            "dag=%s run=%s day=%s RUN_SUCCESS requests=%d 429=%d 503=%d retries=%d",
            DAG_ID, run_id, day, stats.requests, stats.status_429,
            stats.status_503, stats.retries,
        )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Local Airflow-style backfill")
    parser.add_argument("--start", default="2026-11-01")
    parser.add_argument("--end", default="2026-11-07")
    parser.add_argument("--retries", type=int, default=4)
    parser.add_argument("--retry-delay", type=float, default=5.0)
    parser.add_argument("--log-file", default=str(LOG_DIR / "airflow_backfill.log"))
    args = parser.parse_args(argv)

    days = daterange(args.start, args.end)
    logger = setup_logging(args.log_file)
    logger.info(
        "BACKFILL_START %s",
        json.dumps(
            {
                "dag_id": DAG_ID,
                "start": args.start,
                "end": args.end,
                "days": days,
                "task_retries": args.retries,
                "task_retry_delay_s": args.retry_delay,
            },
            ensure_ascii=False,
        ),
    )

    session = requests.Session()
    session.headers.update({"User-Agent": "aztu-w4-2026201143/1.0"})
    runs = []
    try:
        for day in days:
            runs.append(
                run_dag_day(
                    day,
                    logger=logger,
                    session=session,
                    retries=args.retries,
                    retry_delay=args.retry_delay,
                )
            )
    finally:
        session.close()

    summary = {
        "total": len(runs),
        "success": sum(1 for r in runs if r["state"] == "success"),
        "failed": sum(1 for r in runs if r["state"] == "failed"),
        "requests": sum(r["stats"]["requests"] for r in runs),
        "status_429": sum(r["stats"]["status_429"] for r in runs),
        "status_503": sum(r["stats"]["status_503"] for r in runs),
        "retries": sum(r["stats"]["retries"] for r in runs),
        "longest_wait_s": max((r["stats"]["longest_wait_s"] for r in runs), default=0.0),
    }
    payload = {
        "dag_id": DAG_ID,
        "start": args.start,
        "end": args.end,
        "generated_at": utc_now_iso(),
        "runs": runs,
        "summary": summary,
    }
    out = LOG_DIR / "backfill_runs.json"
    out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("BACKFILL_SUMMARY %s", json.dumps(summary, ensure_ascii=False))

    print()
    print(f"DAG {DAG_ID} backfill {args.start} .. {args.end}")
    print(f"{'DAY':<12} {'STATE':<8} {'EXTRACT':<8} {'TRANSFORM':<10} {'LOAD':<8} {'REQ':>4} {'429':>4} {'503':>4}")
    print("-" * 72)
    for run in runs:
        tasks = run["tasks"]
        print(
            f"{run['day']:<12} {run['state']:<8} "
            f"{tasks.get('extract', {}).get('state', 'skipped'):<8} "
            f"{tasks.get('transform', {}).get('state', 'skipped'):<10} "
            f"{tasks.get('load', {}).get('state', 'skipped'):<8} "
            f"{run['stats']['requests']:>4} {run['stats']['status_429']:>4} "
            f"{run['stats']['status_503']:>4}"
        )
    print("-" * 72)
    print(f"success={summary['success']}/{summary['total']}  metadata={out}")
    print()
    return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
