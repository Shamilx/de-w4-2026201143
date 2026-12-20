"""Proof that loading the same day twice is idempotent.

Run after a first load, e.g.:

    python -m src.prove_idempotency --date 2026-11-03

The script snapshots ``gold_sensor_day`` for that day, runs the whole
extract -> transform -> load chain again, snapshots again, and logs the
comparison.  ``COUNT(*)`` and the value checksum must not change.
"""
from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime

import requests

from .config import PIPELINE_LOG
from .load import day_snapshot, snapshot
from .logging_setup import setup_logging
from .pipeline import run_day


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Prove gold upsert idempotency")
    parser.add_argument("--date", default="2026-11-03")
    parser.add_argument("--log-file", default=str(PIPELINE_LOG))
    args = parser.parse_args(argv)

    day = args.date
    logger = setup_logging(args.log_file)
    run_id = f"idem-{datetime.now().strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"

    before_day = day_snapshot(day)
    before_all = snapshot()

    logger.info(
        "IDEMPOTENCY_START %s",
        json.dumps({"run_id": run_id, "day": day, "before": before_day,
                    "total_rows_before": before_all["total_rows"]}, ensure_ascii=False),
    )

    session = requests.Session()
    session.headers.update({"User-Agent": "aztu-w4-2026201143/1.0"})
    try:
        summary, _stats = run_day(day, run_id=run_id, logger=logger, session=session)
    finally:
        session.close()

    after_day = day_snapshot(day)
    after_all = snapshot()

    unchanged = (
        before_day["rows"] == after_day["rows"]
        and before_day["checksum"] == after_day["checksum"]
        and before_all["total_rows"] == after_all["total_rows"]
    )
    proof = {
        "run_id": run_id,
        "day": day,
        "rows_before": before_day["rows"],
        "rows_after": after_day["rows"],
        "checksum_before": before_day["checksum"],
        "checksum_after": after_day["checksum"],
        "total_rows_before": before_all["total_rows"],
        "total_rows_after": after_all["total_rows"],
        "unchanged": unchanged,
        "load_summary": summary["load"],
    }
    logger.info("IDEMPOTENCY_PROOF %s", json.dumps(proof, ensure_ascii=False))

    print()
    print("IDEMPOTENCY PROOF — same day loaded twice")
    print(f"day                : {day}")
    print(f"rows before        : {proof['rows_before']}")
    print(f"rows after         : {proof['rows_after']}")
    print(f"checksum before    : {proof['checksum_before']}")
    print(f"checksum after     : {proof['checksum_after']}")
    print(f"total rows before  : {proof['total_rows_before']}")
    print(f"total rows after   : {proof['total_rows_after']}")
    print(f"unchanged          : {unchanged}")
    print()
    return 0 if unchanged else 1


if __name__ == "__main__":
    raise SystemExit(main())
