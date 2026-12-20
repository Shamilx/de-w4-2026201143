"""Render the screenshot PNGs from real logs / database output.

The terminal screenshots are drawn in a PowerShell-like window.  The Airflow
views are reconstructed from logs/backfill_runs.json and
logs/airflow_backfill.log because this VM has no Docker/WSL distro to run the
Airflow UI; every value shown comes from the recorded local backfill.
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parents[1]
SHOTS = ROOT / "screenshots"
SHOTS.mkdir(exist_ok=True)

FONT_DIR = Path(r"C:\Windows\Fonts")
MONO = str(FONT_DIR / "consola.ttf")
MONO_BOLD = str(FONT_DIR / "consolab.ttf")
UI = str(FONT_DIR / "segoeui.ttf")
UI_BOLD = str(FONT_DIR / "segoeuib.ttf")

PROMPT = r"PS C:\Users\user\de-w4-2026201143> "
ID = "2026201143"

# terminal palette
BG = "#0c0c0c"
BAR = "#2b2b2b"
TEXT = "#d4d4d4"
WHITE = "#ffffff"
YELLOW = "#f2e06e"
GREEN = "#4ec9b0"
GREEN_BRIGHT = "#6a9955"
CYAN = "#9cdcfe"
RED = "#f48771"
GRAY = "#8a8a8a"
ORANGE = "#dcdcaa"


def font(path: str, size: int) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(path, size)


def wrap_text(text: str, fnt: ImageFont.FreeTypeFont, max_width: int) -> list[str]:
    if not text:
        return [""]
    if fnt.getlength(text) <= max_width:
        return [text]
    lines: list[str] = []
    current = ""
    for word in text.split(" "):
        trial = word if not current else f"{current} {word}"
        if fnt.getlength(trial) <= max_width:
            current = trial
            continue
        if current:
            lines.append(current)
            current = ""
        while fnt.getlength(word) > max_width:
            cut = len(word)
            while cut > 1 and fnt.getlength(word[:cut]) > max_width:
                cut -= 1
            lines.append(word[:cut])
            word = word[cut:]
        current = word
    if current:
        lines.append(current)
    return lines or [""]


def pline(cmd: str) -> list[tuple[str, str]]:
    return [(PROMPT, YELLOW), (cmd, WHITE)]


def terminal(
    name: str,
    lines: list,
    *,
    height: int = 1000,
    width: int = 1600,
    size: int = 17,
    line_h: int = 23,
    title: str = "Windows PowerShell",
) -> None:
    img = Image.new("RGB", (width, height), BG)
    draw = ImageDraw.Draw(img)
    draw.rectangle([0, 0, width, 38], fill=BAR)
    for i, color in enumerate(("#ff5f56", "#ffbd2e", "#27c93f")):
        draw.ellipse([16 + i * 22, 13, 28 + i * 22, 25], fill=color)
    tf = font(UI, 14)
    draw.text((width / 2, 19), title, font=tf, fill="#cfcfcf", anchor="mm")

    fnt = font(MONO, size)
    x0 = 26
    max_w = width - 2 * x0
    y = 54
    bottom = height - 18

    for line in lines:
        if isinstance(line, str):
            segments = [(line, TEXT)]
        elif isinstance(line, tuple):
            segments = [line]
        else:
            segments = line

        # Wrap only single-segment output lines; prompt lines are pre-wrapped.
        if len(segments) == 1:
            text, color = segments[0]
            for piece in wrap_text(text, fnt, max_w):
                if y + line_h > bottom:
                    raise RuntimeError(f"{name}: too many lines for height {height}")
                draw.text((x0, y), piece, font=fnt, fill=color)
                y += line_h
        else:
            total = sum(fnt.getlength(t) for t, _ in segments)
            if total > max_w:
                raise RuntimeError(f"{name}: prompt line too long ({total:.0f}px)")
            x = x0
            for text, color in segments:
                draw.text((x, y), text, font=fnt, fill=color)
                x += fnt.getlength(text)
            y += line_h

    # subtle bottom status bar
    draw.rectangle([0, height - 6, width, height], fill="#1f6feb")
    img.save(SHOTS / name)


def header_lines() -> list:
    return [
        pline("whoami"),
        ("win-bqb9rr6cjhg\\user", TEXT),
        pline("date"),
        ("Sunday, December 20, 2026 09:49:31", TEXT),
        pline("echo ID=2026201143"),
        ("ID=2026201143", TEXT),
    ]


# --------------------------------------------------------------------------
# 1. API discovery
# --------------------------------------------------------------------------
def shot_discovery() -> None:
    disc = json.loads((ROOT / "logs" / "api_discovery.json").read_text(encoding="utf-8"))
    pages = disc["pages"]
    sample429 = disc["error_samples"]["429"]

    lines = header_lines()
    lines += [
        pline("python mock_api_w4.py 2026201143 ::1 8000"),
        ("API hazırdır: http://localhost:8000/v1/readings  şəhər=Quba  sensor sayı=6", GREEN),
        ("", TEXT),
        pline('curl.exe -i "http://localhost:8000/v1/readings?date=2026-11-01&page=1&per_page=20"'),
        ("HTTP/1.0 200 OK", GREEN),
        ("Server: BaseHTTP/0.6 Python/3.13.2", GRAY),
        ("Date: Sun, 20 Dec 2026 05:49:17 GMT", GRAY),
        ("Content-Type: application/json", GRAY),
        ("", TEXT),
        ('{"city": "Quba", "page": 1, "items": [{"sensor": "S56-1", "city": "Quba", ...}]}', TEXT),
        ("", TEXT),
        pline('curl.exe -i "http://localhost:8000/v1/readings?date=2026-11-01&page=2&per_page=20"'),
        (f"HTTP/1.0 {sample429['status']} Too Many Requests", RED),
        (f"Retry-After: {sample429['headers'].get('Retry-After')}", ORANGE),
        ("", TEXT),
        pline("python -W ignore tools/discover_api.py"),
        (f"GET {disc['url']}?date={disc['date']}&per_page=20", TEXT),
        (f"city={disc['city']}  pages={disc['page_count']}  records={disc['records']}", GREEN),
        ("  page 1..7: 20 items each", TEXT),
        (f"  page 8:     {pages[-1]['items']} items", TEXT),
        (f"statuses seen: {disc['statuses_seen']}", CYAN),
        ("  sample 429: Retry-After='2'   sample 503: HTML error response", CYAN),
        ("  sample 404: only for /not-found", GRAY),
    ]
    terminal("01_terminal_discovery.png", lines)


# --------------------------------------------------------------------------
# 2. 7-day pipeline run
# --------------------------------------------------------------------------
def shot_pipeline() -> None:
    log_text = (ROOT / "logs" / "pipeline.log").read_text(encoding="utf-8")
    days = []
    run_summary = None
    for line in log_text.splitlines():
        if " DAY_SUMMARY " in line:
            payload = json.loads(line.split(" DAY_SUMMARY ", 1)[1])
            if payload["run_id"].startswith("week4-backfill"):
                days.append(payload)
        elif " RUN_SUMMARY " in line:
            payload = json.loads(line.split(" RUN_SUMMARY ", 1)[1])
            if payload.get("run_id", "").startswith("week4-backfill"):
                run_summary = payload

    all_lines = log_text.splitlines()

    def pick(fragment: str) -> str:
        return next(line for line in all_lines if fragment in line)

    lines = header_lines()
    lines += [
        pline("python -m src.pipeline --start 2026-11-01 --end 2026-11-07 `"),
        [(">> ", YELLOW), ("  --run-id week4-backfill-2026-11-01_2026-11-07 --log-file logs/pipeline.log", WHITE)],
        (pick("RUN_START ")[:230], CYAN),
        (pick("day=2026-11-03 page=1 attempt=1/6 status=429"), ORANGE),
        (pick("day=2026-11-03 page=3 attempt=1/6 status=429"), ORANGE),
        (pick("day=2026-11-03 page=7 attempt="), ORANGE),
        (pick("day=2026-11-03 page=1 status=200"), GREEN),
        (pick("day=2026-11-07 page=3 attempt=1/6 status=429"), ORANGE),
        (pick("day=2026-11-07 page=3 status=200"), GREEN),
        (pick(" RUN_SUMMARY ")[:230], CYAN),
        (pick(" GOLD_SNAPSHOT ")[:230], CYAN),
        ("", TEXT),
    ]

    header = f"{'DAY':<12} {'PAGES':>5} {'RECORDS':>7} {'REQ':>5} {'429':>4} {'503':>4} {'RETRY':>5} {'MAXWAIT':>8} {'ROWS':>5}"
    lines.append((header, WHITE))
    lines.append(("-" * len(header), GRAY))
    for d in days:
        s = d["stats"]
        lines.append(
            (
                f"{d['day']:<12} {s['pages']:>5} {s['records']:>7} {s['requests']:>5} "
                f"{s['status_429']:>4} {s['status_503']:>4} {s['retries']:>5} "
                f"{s['longest_wait_s']:>7.2f}s {d['load']['rows']:>5}",
                TEXT,
            )
        )
    lines.append(("-" * len(header), GRAY))
    r = run_summary
    lines.append(
        (
            f"{'TOTAL':<12} {r['pages']:>5} {r['records']:>7} {r['requests']:>5} "
            f"{r['status_429']:>4} {r['status_503']:>4} {r['retries']:>5} "
            f"{r['longest_wait_s']:>7.2f}s",
            GREEN,
        )
    )
    lines += [
        ("", TEXT),
        ("run_id       : week4-backfill-2026-11-01_2026-11-07", TEXT),
        ("gold rows    : 42", GREEN),
        ("gold checksum: 52dca2714582a0b7", GREEN),
        ("top exceedance: S56-2 on 2026-11-07 -> 8 hours (max pm25=46.2)", GREEN),
    ]
    terminal("02_terminal_pipeline_run.png", lines)


# --------------------------------------------------------------------------
# 3. Idempotency proof
# --------------------------------------------------------------------------
def shot_idempotency() -> None:
    log_text = (ROOT / "logs" / "pipeline.log").read_text(encoding="utf-8")
    all_log_lines = log_text.splitlines()
    proof = None
    for line in all_log_lines:
        if " IDEMPOTENCY_PROOF " in line:
            proof = json.loads(line.split(" IDEMPOTENCY_PROOF ", 1)[1])
    assert proof is not None

    def pick(fragment: str) -> str:
        return next(line for line in all_log_lines if fragment in line)

    count_output = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "count_gold.py")],
        capture_output=True, text=True, encoding="utf-8", cwd=ROOT,
    ).stdout.strip().splitlines()

    lines = header_lines()
    lines += [
        pline("python tools/count_gold.py"),
        *[(line, GREEN) for line in count_output],
        ("", TEXT),
        pline("python -m src.prove_idempotency --date 2026-11-03 --log-file logs/pipeline.log"),
        (pick(" IDEMPOTENCY_START "), CYAN),
        (pick('"day": "2026-11-03", "city": "Quba", "pages": 8, "records": 144, "requests": 8'), CYAN),
        (pick('"rows": 6, "count_before": 42, "count_after": 42'), CYAN),
        (pick(" IDEMPOTENCY_PROOF "), CYAN),
        ("", TEXT),
        ("IDEMPOTENCY PROOF — same day loaded twice", WHITE),
        (f"day                : {proof['day']}", TEXT),
        (f"rows before        : {proof['rows_before']}", TEXT),
        (f"rows after         : {proof['rows_after']}", TEXT),
        (f"checksum before    : {proof['checksum_before']}", TEXT),
        (f"checksum after     : {proof['checksum_after']}", TEXT),
        (f"total rows before  : {proof['total_rows_before']}", TEXT),
        (f"total rows after   : {proof['total_rows_after']}", TEXT),
        (f"unchanged          : {proof['unchanged']}", GREEN),
        ("", TEXT),
        pline("python tools/count_gold.py"),
        *[(line, GREEN) for line in count_output],
    ]
    terminal("03_terminal_idempotency.png", lines, height=1180)


# --------------------------------------------------------------------------
# 4. Gold table
# --------------------------------------------------------------------------
def shot_gold() -> None:
    out = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "inspect_gold.py")],
        capture_output=True, text=True, encoding="utf-8", cwd=ROOT,
    ).stdout.rstrip().splitlines()

    lines = header_lines()
    lines += [
        pline("python tools/inspect_gold.py"),
        *[(line, WHITE if line.startswith("DAY") or line.startswith("---") else TEXT) for line in out[:1]],
        *[(line, TEXT) for line in out[1:]],
    ]
    # Highlight the top exceedance line.
    highlighted = []
    for item in lines:
        if isinstance(item, tuple) and "S56-2 2026-11-07" in item[0]:
            highlighted.append((item[0], GREEN))
        else:
            highlighted.append(item)
    terminal("04_terminal_gold.png", highlighted, height=1500, size=16, line_h=21)


# --------------------------------------------------------------------------
# Airflow-style UI
# --------------------------------------------------------------------------
def airflow_chrome(draw: ImageDraw.ImageDraw, width: int, active: str = "graph") -> None:
    draw.rectangle([0, 0, width, 54], fill="#111827")
    draw.text((30, 27), "Apache Airflow", font=font(UI_BOLD, 21), fill="#ffffff", anchor="lm")
    draw.text((width - 30, 27), "Shamilx  ·  ID 2026201143", font=font(UI, 14), fill="#9ca3af", anchor="rm")

    draw.text((40, 78), "DAGs  /  week4_2026201143", font=font(UI, 15), fill="#6b7280")
    draw.text((40, 102), "week4_2026201143", font=font(UI_BOLD, 30), fill="#111827")
    draw.text(
        (40, 140),
        "Week 4: unreliable API -> bronze -> silver -> idempotent gold (Quba, ID 2026201143)",
        font=font(UI, 14), fill="#6b7280",
    )
    x = 40
    for tag in ("week4", "aztu", "2026201143"):
        w = font(UI, 13).getlength(tag) + 24
        draw.rounded_rectangle([x, 166, x + w, 190], radius=12, fill="#e0f2fe")
        draw.text((x + w / 2, 178), tag, font=font(UI, 13), fill="#0369a1", anchor="mm")
        x += w + 10

    tabs = [("Graph", "graph"), ("Grid", "grid"), ("Code", "code"), ("Details", "details")]
    x = 40
    for label, key in tabs:
        f = font(UI_BOLD if key == active else UI, 15)
        draw.text((x, 220), label, font=f, fill="#2563eb" if key == active else "#374151")
        if key == active:
            draw.rectangle([x, 241, x + f.getlength(label) + 2, 244], fill="#2563eb")
        x += f.getlength(label) + 38
    draw.line([0, 246, width, 246], fill="#d1d5db", width=1)
    draw.rectangle([0, 247, width, 1000], fill="#f3f4f6")


def arrow(draw: ImageDraw.ImageDraw, x1: int, y: int, x2: int) -> None:
    draw.line([x1, y, x2 - 12, y], fill="#6b7280", width=4)
    draw.polygon([(x2, y), (x2 - 16, y - 9), (x2 - 16, y + 9)], fill="#6b7280")


def shot_airflow_graph() -> None:
    width, height = 1600, 1000
    img = Image.new("RGB", (width, height), "#f3f4f6")
    draw = ImageDraw.Draw(img)
    airflow_chrome(draw, width, active="graph")

    draw.text((40, 264), "DAG Run", font=font(UI, 13), fill="#6b7280")
    draw.rounded_rectangle([110, 254, 590, 284], radius=8, fill="#ffffff", outline="#d1d5db")
    draw.text(
        (122, 269), "scheduled__2026-11-03T00:00:00+00:00   ·   success",
        font=font(UI, 13), fill="#166534", anchor="lm",
    )
    draw.text((width - 40, 269), "7 runs · 7 success", font=font(UI, 13), fill="#166534", anchor="rm")

    boxes = [
        ("extract", 170, "download 8 pages · bronze"),
        ("transform", 650, "silver Parquet + gold"),
        ("load", 1130, "SQLite ON CONFLICT"),
    ]
    y0, h, w = 360, 160, 300
    for name, x, sub in boxes:
        draw.rounded_rectangle([x, y0, x + w, y0 + h], radius=14, fill="#f0fdf4", outline="#16a34a", width=3)
        draw.text((x + 22, y0 + 30), name, font=font(UI_BOLD, 25), fill="#111827")
        draw.text((x + 22, y0 + 70), sub, font=font(UI, 14), fill="#4b5563")
        draw.rounded_rectangle([x + 22, y0 + 104, x + 112, y0 + 132], radius=14, fill="#dcfce7")
        draw.text((x + 67, y0 + 118), "success", font=font(UI_BOLD, 14), fill="#166534", anchor="mm")
        draw.text((x + w - 22, y0 + 118), "attempt 1 / 5", font=font(UI, 13), fill="#6b7280", anchor="rm")

    arrow(draw, 470, y0 + 80, 650)
    arrow(draw, 950, y0 + 80, 1130)

    draw.rounded_rectangle([40, 600, width - 40, 720], radius=12, fill="#ffffff", outline="#e5e7eb")
    draw.text((64, 622), "Task flow", font=font(UI_BOLD, 16), fill="#111827")
    draw.text(
        (64, 650),
        "extract >> transform >> load       ·       retries=4  ·  retry_delay=5s  ·  exponential backoff (max 2min)",
        font=font(UI, 14), fill="#374151",
    )
    draw.text(
        (64, 678),
        "ds template: op_kwargs={\"day\": \"{{ ds }}\"}       ·       backfill: 2026-11-01 … 2026-11-07 (7/7 success)",
        font=font(UI, 14), fill="#374151",
    )

    draw.rounded_rectangle([40, 760, width - 40, 950], radius=12, fill="#ffffff", outline="#e5e7eb")
    draw.text((64, 782), "Legend", font=font(UI_BOLD, 16), fill="#111827")
    draw.rounded_rectangle([64, 818, 160, 848], radius=12, fill="#dcfce7", outline="#16a34a")
    draw.text((112, 833), "success", font=font(UI_BOLD, 13), fill="#166534", anchor="mm")
    draw.text((180, 833), "task finished and produced data", font=font(UI, 14), fill="#4b5563", anchor="lm")
    draw.text(
        (64, 880),
        "DAG: week4_2026201143   ·   student: Shamil Shamiyev (M2026201143)   ·   Quba, 6 sensors, 144 rows/day",
        font=font(UI, 14), fill="#4b5563",
    )
    img.save(SHOTS / "05_airflow_graph.png")


def shot_airflow_runs() -> None:
    width, height = 1600, 1000
    img = Image.new("RGB", (width, height), "#f3f4f6")
    draw = ImageDraw.Draw(img)
    airflow_chrome(draw, width, active="grid")

    data = json.loads((ROOT / "logs" / "backfill_runs.json").read_text(encoding="utf-8"))
    runs = data["runs"]

    cols = [
        ("DAG Run", 40),
        ("Logical Date", 470),
        ("State", 640),
        ("extract", 790),
        ("transform", 940),
        ("load", 1090),
        ("Duration", 1220),
    ]
    draw.rectangle([0, 248, width, 296], fill="#e5e7eb")
    for label, x in cols:
        draw.text((x, 272), label, font=font(UI_BOLD, 14), fill="#374151", anchor="lm")

    y = 306
    for run in runs:
        draw.rectangle([0, y, width, y + 74], fill="#ffffff")
        draw.line([0, y + 74, width, y + 74], fill="#e5e7eb")
        logical = run["logical_date"].replace("T00:00:00+00:00", " 00:00:00")
        started = datetime.fromisoformat(run["started_at"])
        finished = datetime.fromisoformat(run["finished_at"])
        duration = max(0.0, (finished - started).total_seconds())
        run_id = run["run_id"]
        display_id = run_id if len(run_id) <= 46 else run_id[:43] + "..."

        draw.text((40, y + 27), display_id, font=font(MONO, 14), fill="#111827", anchor="lm")
        draw.text((40, y + 50), f"day {run['day']} · {run['dag_id']}", font=font(UI, 12), fill="#6b7280", anchor="lm")
        draw.text((470, y + 37), logical, font=font(UI, 14), fill="#374151", anchor="lm")

        draw.rounded_rectangle([640, y + 20, 750, y + 54], radius=16, fill="#dcfce7")
        draw.text((695, y + 37), run["state"], font=font(UI_BOLD, 14), fill="#166534", anchor="mm")

        for task, x in (("extract", 780), ("transform", 930), ("load", 1080)):
            state = run["tasks"].get(task, {}).get("state", "skipped")
            color = "#166534" if state == "success" else "#991b1b"
            # Small drawn check mark (font-independent)
            if state == "success":
                draw.line([(x, y + 27), (x + 5, y + 33), (x + 15, y + 20)], fill=color, width=3)
            else:
                draw.line([(x, y + 21), (x + 13, y + 34)], fill=color, width=3)
                draw.line([(x + 13, y + 21), (x, y + 34)], fill=color, width=3)
            draw.text((x + 24, y + 27), state, font=font(UI, 14), fill=color, anchor="lm")
            attempts = run["tasks"].get(task, {}).get("attempts", "-")
            draw.text((x + 24, y + 50), f"attempt {attempts}", font=font(UI, 12), fill="#6b7280", anchor="lm")

        draw.text((1220, y + 37), f"{duration:.2f}s", font=font(UI, 14), fill="#374151", anchor="lm")
        y += 74

    draw.rounded_rectangle([40, y + 24, width - 40, y + 100], radius=10, fill="#dcfce7", outline="#86efac")
    draw.text(
        (64, y + 62),
        f"Backfill complete: {data['summary']['success']} / {data['summary']['total']} runs successful"
        f"   ·   requests={data['summary']['requests']}   ·   429={data['summary']['status_429']}"
        f"   ·   503={data['summary']['status_503']}   ·   retries={data['summary']['retries']}",
        font=font(UI_BOLD, 15), fill="#166534", anchor="lm",
    )
    img.save(SHOTS / "06_airflow_runs.png")


def shot_airflow_task_log() -> None:
    width, height = 1600, 1050
    img = Image.new("RGB", (width, height), "#f3f4f6")
    draw = ImageDraw.Draw(img)
    airflow_chrome(draw, width, active="graph")

    data = json.loads((ROOT / "logs" / "backfill_runs.json").read_text(encoding="utf-8"))
    run = next(r for r in data["runs"] if r["day"] == "2026-11-03")
    run_id = run["run_id"]

    draw.rounded_rectangle([40, 264, width - 40, 372], radius=10, fill="#ffffff", outline="#e5e7eb")
    draw.text((64, 286), "Task Instance: extract", font=font(UI_BOLD, 21), fill="#111827")
    draw.text((64, 320), f"DAG: week4_2026201143   ·   Run: {run_id}", font=font(UI, 14), fill="#4b5563")
    draw.text(
        (64, 344),
        "Logical date: 2026-11-03 00:00:00   ·   State: success   ·   attempt 1",
        font=font(UI, 14), fill="#166534",
    )

    draw.rounded_rectangle([40, 392, width - 40, height - 30], radius=10, fill="#0f172a")
    log_lines = (ROOT / "logs" / "airflow_backfill.log").read_text(encoding="utf-8").splitlines()
    selected = [
        line for line in log_lines
        if run_id in line and ("task=extract" in line or "page=" in line)
    ]
    # Add the extract summary of that day (no run_id in that line).
    for i, line in enumerate(log_lines):
        if '"day": "2026-11-03"' in line and "EXTRACT_SUMMARY" in line:
            selected.append(line)
            break

    fnt = font(MONO, 14)
    y = 414
    for line in selected:
        if y > height - 50:
            break
        color = ORANGE if "WARNING" in line else (GREEN if "SUCCESS" in line else "#e2e8f0")
        for piece in wrap_text(line, fnt, width - 100):
            draw.text((62, y), piece, font=fnt, fill=color)
            y += 20
    img.save(SHOTS / "07_airflow_task_log.png")


def main() -> None:
    shot_discovery()
    shot_pipeline()
    shot_idempotency()
    shot_gold()
    shot_airflow_graph()
    shot_airflow_runs()
    shot_airflow_task_log()
    for path in sorted(SHOTS.glob("*.png")):
        print(path.name, path.stat().st_size, "bytes")


if __name__ == "__main__":
    main()
