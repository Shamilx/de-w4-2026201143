"""HTTP client for the deliberately unreliable Week 4 API.

Design goals
------------
* one timeout policy for every request;
* retry only on transient conditions (429/5xx, timeouts, connection errors);
* exponential backoff with equal jitter, but never earlier than ``Retry-After``;
* return the *raw* response body so the extractor can persist bronze bytes.
"""
from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Any, Iterator

import requests

from .config import (
    API_URL,
    BACKOFF_BASE,
    BACKOFF_CAP,
    MAX_ATTEMPTS,
    PER_PAGE,
    REQUEST_TIMEOUT,
    RETRY_STATUSES,
)
from .stats import DayStats


class ApiError(RuntimeError):
    """Base class for API failures."""


class NonRetryableApiError(ApiError):
    """4xx (other than 429) or malformed payload — retrying cannot help."""


class RetriesExhausted(ApiError):
    """The retry budget was spent without a 200 response."""


@dataclass
class FetchResult:
    page: int
    status: int
    payload: dict[str, Any]
    raw: bytes
    headers: dict[str, str]
    attempts: int


def _retry_after_seconds(headers: Any) -> float | None:
    value = headers.get("Retry-After") if headers else None
    if value is None:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return None


def compute_wait(
    attempt_index: int,
    retry_after: float | None,
    *,
    base: float = BACKOFF_BASE,
    cap: float = BACKOFF_CAP,
    rng: random.Random | None = None,
) -> float:
    """Return the sleep before the next attempt.

    ``attempt_index`` is 0 for the first retry.  The exponential part is
    ``min(cap, base * 2**attempt_index)`` with *equal jitter*: half fixed,
    half random.  If the server sent ``Retry-After`` we wait at least that
    long (plus a small jitter so all clients do not wake up together).
    """
    rng = rng or random
    exp = min(cap, base * (2 ** attempt_index))
    jittered = exp / 2 + rng.uniform(0, exp / 2)
    if retry_after is not None:
        return retry_after + rng.uniform(0, min(0.25, max(0.05, retry_after * 0.1)))
    return jittered


def fetch_page(
    day: str,
    page: int,
    *,
    session: requests.Session,
    logger,
    stats: DayStats,
    run_id: str,
    per_page: int = PER_PAGE,
    max_attempts: int = MAX_ATTEMPTS,
    base: float = BACKOFF_BASE,
    cap: float = BACKOFF_CAP,
    sleep=time.sleep,
    rng: random.Random | None = None,
) -> FetchResult:
    """Fetch one page, retrying transient failures.

    The function is deliberately explicit instead of using ``urllib3.Retry``
    so the behaviour can be explained line by line during the defence.
    """
    rng = rng or random
    params = {"date": day, "page": page, "per_page": per_page}
    last_problem = "unknown"

    for attempt in range(1, max_attempts + 1):
        stats.requests += 1
        try:
            response = session.get(API_URL, params=params, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            stats.network_errors += 1
            last_problem = f"{type(exc).__name__}: {exc}"
            if attempt == max_attempts:
                break
            wait = compute_wait(attempt - 1, None, base=base, cap=cap, rng=rng)
            stats.retries += 1
            stats.waits_s.append(wait)
            logger.warning(
                "run=%s day=%s page=%d attempt=%d/%d network_error=%s wait=%.2fs retry=%d",
                run_id, day, page, attempt, max_attempts, last_problem, wait, stats.retries,
            )
            sleep(wait)
            continue

        status = response.status_code
        if status == 200:
            stats.status_200 += 1
            try:
                payload = response.json()
            except ValueError as exc:
                raise NonRetryableApiError(
                    f"day={day} page={page}: 200 but invalid JSON: {exc}"
                ) from exc
            if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
                raise NonRetryableApiError(
                    f"day={day} page={page}: 200 but unexpected payload shape"
                )
            return FetchResult(
                page=page,
                status=status,
                payload=payload,
                raw=response.content,
                headers=dict(response.headers),
                attempts=attempt,
            )

        if status == 429:
            stats.status_429 += 1
        elif status == 503:
            stats.status_503 += 1
        else:
            stats.status_other += 1

        last_problem = f"HTTP {status}"
        if status not in RETRY_STATUSES:
            raise NonRetryableApiError(
                f"day={day} page={page}: HTTP {status} is not retryable: "
                f"{response.text[:200]!r}"
            )

        retry_after = _retry_after_seconds(response.headers)
        if attempt == max_attempts:
            break
        wait = compute_wait(attempt - 1, retry_after, base=base, cap=cap, rng=rng)
        stats.retries += 1
        stats.waits_s.append(wait)
        logger.warning(
            "run=%s day=%s page=%d attempt=%d/%d status=%d retry_after=%s wait=%.2fs retry=%d",
            run_id, day, page, attempt, max_attempts, status,
            "none" if retry_after is None else f"{retry_after:g}s", wait, stats.retries,
        )
        sleep(wait)

    raise RetriesExhausted(
        f"day={day} page={page}: gave up after {max_attempts} attempts ({last_problem})"
    )


def iter_pages(
    day: str,
    *,
    session: requests.Session,
    logger,
    stats: DayStats,
    run_id: str,
    per_page: int = PER_PAGE,
    max_attempts: int = MAX_ATTEMPTS,
    base: float = BACKOFF_BASE,
    cap: float = BACKOFF_CAP,
    sleep=time.sleep,
    max_pages: int = 1000,
) -> Iterator[FetchResult]:
    """Yield pages until a short page proves that the collection ended."""
    page = 1
    while page <= max_pages:
        result = fetch_page(
            day, page,
            session=session, logger=logger, stats=stats, run_id=run_id,
            per_page=per_page, max_attempts=max_attempts, base=base, cap=cap,
            sleep=sleep,
        )
        items = result.payload["items"]
        stats.pages += 1
        stats.records += len(items)
        logger.info(
            "run=%s day=%s page=%d status=200 items=%d attempts=%d",
            run_id, day, page, len(items), result.attempts,
        )
        yield result
        # A page shorter than per_page is the last page.  An empty page also
        # stops the loop, which covers a collection whose size is a multiple
        # of per_page.
        if len(items) < per_page:
            return
        page += 1
    raise ApiError(f"day={day}: pagination did not terminate after {max_pages} pages")
