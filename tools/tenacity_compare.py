"""The same retry policy expressed with ``tenacity`` (learning experiment).

Run:
    python tools/tenacity_compare.py --date 2026-11-01 --page 1

The main pipeline keeps an explicit loop (src/api_client.py) because the
Retry-After rule and the exact "do not retry other 4xx" decision are easier to
show line by line during the defence.
"""
from __future__ import annotations

import argparse
import random
import time

import requests
from tenacity import RetryCallState, retry, retry_if_exception_type, stop_after_attempt

DEFAULT_URL = "http://localhost:8000/v1/readings"
RETRY_STATUSES = {429, 500, 502, 503, 504}


class Retryable(Exception):
    def __init__(self, status: int, retry_after: float | None = None):
        super().__init__(f"HTTP {status}")
        self.status = status
        self.retry_after = retry_after


def wait_strategy(state: RetryCallState) -> float:
    exc = state.outcome.exception() if state.outcome else None
    if isinstance(exc, Retryable) and exc.retry_after is not None:
        return exc.retry_after + random.uniform(0, 0.25)
    exp = min(30.0, 1.0 * (2 ** (state.attempt_number - 1)))
    return exp / 2 + random.uniform(0, exp / 2)


@retry(
    retry=retry_if_exception_type(Retryable),
    stop=stop_after_attempt(6),
    wait=wait_strategy,
    reraise=True,
)
def fetch(session: requests.Session, url: str, date: str, page: int, per_page: int = 20) -> dict:
    response = session.get(
        url, params={"date": date, "page": page, "per_page": per_page}, timeout=(3.05, 10)
    )
    if response.status_code == 200:
        return response.json()
    if response.status_code in RETRY_STATUSES:
        retry_after = response.headers.get("Retry-After")
        raise Retryable(
            response.status_code,
            float(retry_after) if retry_after is not None else None,
        )
    response.raise_for_status()
    raise RuntimeError("unreachable")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--date", default="2026-11-01")
    parser.add_argument("--page", type=int, default=1)
    parser.add_argument("--per-page", type=int, default=20)
    args = parser.parse_args()

    session = requests.Session()
    started = time.perf_counter()
    try:
        payload = fetch(session, args.url, args.date, args.page, args.per_page)
    finally:
        session.close()
    elapsed = time.perf_counter() - started
    print(
        f"tenacity fetch OK: date={args.date} page={args.page} "
        f"city={payload['city']} items={len(payload['items'])} elapsed={elapsed:.2f}s"
    )


if __name__ == "__main__":
    main()
