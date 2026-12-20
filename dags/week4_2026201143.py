"""Airflow DAG for Week 4 — ``week4_2026201143``.

Backfill the assignment period with:

    airflow dags backfill week4_2026201143 -s 2026-11-01 -e 2026-11-08

``-e`` is exclusive in Airflow, so this creates seven runs:
2026-11-01 … 2026-11-07.  Each task receives the logical date through the
``ds`` template and the same Python functions used by the local CLI.
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import STUDENT_ID  # noqa: E402
from src.extract import extract_day  # noqa: E402
from src.load import load_day  # noqa: E402
from src.logging_setup import setup_logging  # noqa: E402
from src.transform import transform_day  # noqa: E402

DAG_ID = f"week4_{STUDENT_ID}"


def _run_id(context: dict) -> str:
    return context.get("run_id") or f"manual__{context['ds']}"


def _extract(day: str, **context) -> dict:
    logger = setup_logging()
    logger.info("airflow dag=%s run=%s day=%s task=extract", DAG_ID, _run_id(context), day)
    return extract_day(day, run_id=_run_id(context), logger=logger).to_dict()


def _transform(day: str, **context) -> dict:
    logger = setup_logging()
    logger.info("airflow dag=%s run=%s day=%s task=transform", DAG_ID, _run_id(context), day)
    return transform_day(day, run_id=_run_id(context), logger=logger).to_dict()


def _load(day: str, **context) -> dict:
    logger = setup_logging()
    logger.info("airflow dag=%s run=%s day=%s task=load", DAG_ID, _run_id(context), day)
    return load_day(day, run_id=_run_id(context), logger=logger).to_dict()


default_args = {
    "owner": "Shamilx",
    "depends_on_past": False,
    "retries": 4,
    "retry_delay": dt.timedelta(seconds=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": dt.timedelta(minutes=2),
    "execution_timeout": dt.timedelta(minutes=20),
}

with DAG(
    dag_id=DAG_ID,
    description="Week 4: unreliable API -> bronze -> silver -> idempotent gold (Quba, ID 2026201143)",
    start_date=dt.datetime(2026, 11, 1),
    schedule=None,
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["week4", "aztu", STUDENT_ID],
    doc_md=__doc__,
) as dag:
    extract = PythonOperator(
        task_id="extract",
        python_callable=_extract,
        op_kwargs={"day": "{{ ds }}"},
    )
    transform = PythonOperator(
        task_id="transform",
        python_callable=_transform,
        op_kwargs={"day": "{{ ds }}"},
    )
    load = PythonOperator(
        task_id="load",
        python_callable=_load,
        op_kwargs={"day": "{{ ds }}"},
    )

    extract >> transform >> load
