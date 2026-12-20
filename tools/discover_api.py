"""Discovery run for step 1: page count and observed status codes."""
from __future__ import annotations

import json
import time
from collections import Counter
from pathlib import Path

import requests

URL = "http://localhost:8000/v1/readings"
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "logs" / "api_discovery.json"


def main() -> None:
    session = requests.Session()
    statuses: Counter[int] = Counter()
    pages = []
    page = 1
    while True:
        for _ in range(12):
            response = session.get(
                URL,
                params={"date": "2026-11-01", "page": page, "per_page": 20},
                timeout=5,
            )
            statuses[response.status_code] += 1
            if response.status_code == 200:
                break
            time.sleep(0.5 if response.status_code == 503 else 1.0)
        else:
            raise RuntimeError(f"page {page} never returned 200")
        payload = response.json()
        items = len(payload["items"])
        pages.append({"page": page, "items": items, "city": payload["city"]})
        if items < 20:
            break
        page += 1

    samples: dict[str, dict] = {}
    for _ in range(60):
        response = session.get(
            URL,
            params={"date": "2026-11-01", "page": 1, "per_page": 20},
            timeout=5,
        )
        statuses[response.status_code] += 1
        key = str(response.status_code)
        if response.status_code in (429, 503) and key not in samples:
            samples[key] = {
                "status": response.status_code,
                "headers": dict(response.headers),
                "body": response.text[:240],
            }
        if len(samples) == 2:
            break

    not_found = session.get("http://localhost:8000/not-found", timeout=5)
    statuses[not_found.status_code] += 1
    samples[str(not_found.status_code)] = {
        "status": not_found.status_code,
        "headers": dict(not_found.headers),
        "body": not_found.text[:240],
    }
    session.close()

    result = {
        "url": URL,
        "date": "2026-11-01",
        "per_page": 20,
        "city": pages[0]["city"],
        "pages": pages,
        "page_count": len(pages),
        "records": sum(p["items"] for p in pages),
        "statuses_seen": {str(k): v for k, v in sorted(statuses.items())},
        "error_samples": samples,
    }
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"GET {URL}?date=2026-11-01&per_page=20")
    print(f"city={result['city']}  pages={result['page_count']}  records={result['records']}")
    for p in pages:
        print(f"  page {p['page']}: {p['items']:>2} items")
    print("statuses seen:", dict(sorted(statuses.items())))
    for code, sample in sorted(samples.items()):
        retry_after = sample["headers"].get("Retry-After")
        print(f"  sample {code}: Retry-After={retry_after!r}")


if __name__ == "__main__":
    main()
